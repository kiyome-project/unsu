//! The Raft group ID (rulings M4d-Q88, Q94 to Q98): its file, and who may name it.
//!
//! A server rebuilt with `bootstrap = true` founds a group of its own. The ID in front of every
//! `0x55` frame keeps the two groups apart, so the rebuilt server cannot take the live cluster
//! over and lose acknowledged writes. An ID comes from three sources only: `Bootstrap::Single`
//! on a Raft that holds nothing, the first `LogEntry::Group` applied, and the leader of this
//! server: with a matched append ([`follows_member`]), or with the snapshot or the entries that
//! make a joining server part of the group. It is no secret and no authentication: that is TLS.
//!
//! A group that none of these named is named by its leader through the log ([`run_naming`]). Each
//! server announces its group in the LAN pool ([`announce`]), so that no leader adds the servers
//! of another group (ruling M4d-Q97).

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, Weak};
use std::time::Duration;

use kiyome_core::{Clock, Rng};
use kiyome_gossip::{MemberStatus, Pool, Transport};
use kiyome_raft::openraft::{BasicNode, Membership, Vote};
use tokio_util::sync::CancellationToken;
use tracing::{error, warn};
use unsu_rpc::{GROUP_LEN, Group, group_hex, group_id};

use crate::gossip::{GROUP_TAG, MemberView};
use crate::leader::Members;
use crate::offload::in_place;
use crate::raft::{logged, sync_dir};
use crate::reconcile::{ServerMember, server_member};
use crate::server::write_aside;
use crate::{Server, StartError};

/// This server's group ID and the file that keeps it, `raft/group`: 32 hex digits and a newline.
/// Clones share both.
#[derive(Debug, Clone)]
pub(crate) struct GroupFile {
    path: Arc<Path>,
    group: Group,
    /// Whether the file holds the ID.
    stored: Arc<AtomicBool>,
    /// Held while the file is written and synced: wait for it in [`in_place`] only.
    writing: Arc<Mutex<()>>,
    /// See [`GroupFile::proposal`].
    drawn: Arc<OnceLock<[u8; GROUP_LEN]>>,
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
                return Ok(Self::unknown(raft_dir));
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

    /// No ID known, whatever the file in `raft_dir` holds: for a Raft that holds nothing.
    pub(crate) fn unknown(raft_dir: &Path) -> Self {
        Self::new(raft_dir.join("group"), Group::default(), false)
    }

    fn new(path: PathBuf, group: Group, stored: bool) -> Self {
        Self {
            path: Arc::from(path),
            group,
            stored: Arc::new(AtomicBool::new(stored)),
            writing: Arc::default(),
            drawn: Arc::default(),
        }
    }

    pub(crate) fn group(&self) -> &Group {
        &self.group
    }

    /// The ID to propose for the group (ruling M4d-Q95): the one known, else a random one, the
    /// same for the life of the process, as a proposal that timed out may still commit.
    pub(crate) fn proposal(&self, rng: &dyn Rng) -> [u8; GROUP_LEN] {
        let drawn = || *self.drawn.get_or_init(|| draw(rng));
        self.group.get().unwrap_or_else(drawn)
    }

    /// Whether the ID is known and in the file.
    pub(crate) fn stored(&self) -> bool {
        self.stored.load(Ordering::SeqCst)
    }

    /// Draws a new ID and stores it, in place of a file that is there: for the founder of a
    /// group, before it initialises Raft (ruling M4d-Q95 (a)).
    ///
    /// # Errors
    /// The write's; also when an ID is known already, so no group is founded under the ID of
    /// another.
    pub(crate) fn create(&self, rng: &dyn Rng) -> io::Result<()> {
        let id = draw(rng);
        if self.group.get().is_some() || !self.group.set(id) {
            // unsu text
            return Err(io::Error::other("a new Raft group needs a new ID"));
        }
        self.store()?;
        tracing::info!(group = %group_hex(&id), "new Raft group"); // unsu text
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
        in_place(|| {
            let _writing = self.writing.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(id) = self.group.get() {
                write_aside(&self.path, format!("{}\n", group_hex(&id)).as_bytes())?;
                self.sync()?;
                self.stored.store(true, Ordering::SeqCst);
            }
            Ok(())
        })
    }

    /// Syncs the directory of the file.
    fn sync(&self) -> io::Result<()> {
        self.path.parent().map_or(Ok(()), sync_dir)
    }
}

/// A new random ID.
fn draw(rng: &dyn Rng) -> [u8; GROUP_LEN] {
    let id = (u128::from(rng.next_u64()) << 64) | u128::from(rng.next_u64());
    id.to_be_bytes()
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

/// The LAN tag [`GROUP_TAG`] of a server without an ID that is a voter in its own effective
/// membership: "in a group, ID unknown" (ruling M4d-Q97).
pub(crate) const UNSET: &str = "00000000000000000000000000000000";

/// How often [`run_naming`] and [`announce`] look again.
const EVERY: Duration = Duration::from_secs(1); // ruling: M4d-Q95
/// How long every member must be seen alive without an ID before a leader whose log does not
/// prove that there was none proposes a new one.
const QUIET: Duration = Duration::from_secs(30); // ruling: M4d-Q95
/// How often a leader that lost its ID says so.
const LOST_EVERY: Duration = Duration::from_secs(60); // ruling: M4d-Q95

/// What a member's [`GROUP_TAG`] says (ruling M4d-Q97). It never names the group of the server
/// that reads it (ruling M4d-Q95).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GroupTag {
    /// No tag: a server that may be joining.
    Absent,
    /// [`UNSET`].
    Unset,
    /// The ID of its group.
    Id([u8; GROUP_LEN]),
}

impl GroupTag {
    /// The tag of `m`; `None` when it is neither an ID nor zeros.
    pub(crate) fn of(m: &MemberView) -> Option<Self> {
        match m.tags.get(GROUP_TAG).map(String::as_str) {
            None => Some(Self::Absent),
            Some(UNSET) => Some(Self::Unset),
            Some(id) => group_id(id).map(Self::Id),
        }
    }
}

/// How long a member must show the ID of another group, without a break, before it counts as one of
/// it (unsu value). A stale or forged tag of a live server is refuted within a few gossip rounds.
// ruling: M4d-Q97
const SETTLED: Duration = Duration::from_secs(5);

/// How long the group in the pool must have been the only one before a joining server follows its
/// leader (unsu value): `retry_join` asks one server after the other, and the first may be a stray
/// that has not met the others. Not for a leader without an ID ([`may_follow`]).
// ruling: M4d-Q119
const SAME: Duration = Duration::from_secs(1);

/// What [`Server::may_join`] goes by.
#[derive(Default)]
pub(crate) struct Joining {
    /// The LAN pool, once it runs. Weak: it must be the last to stop (ruling M4d-Q31).
    lan: OnceLock<Weak<dyn Members>>,
    seen: Mutex<Seen>,
}

/// What the last Raft frames met.
#[derive(Default)]
struct Seen {
    /// The group tags in the pool, and since when they are the same.
    tags: Vec<String>,
    since: Option<Duration>,
    /// The refusals, by the text that is logged of them.
    refused: BTreeMap<&'static str, Refused>,
}

/// Frames refused in one hold: the first, the last, and whether it was logged.
struct Refused {
    first: Duration,
    last: Duration,
    told: bool,
}

/// The group tags in the LAN pool, and the names of the servers that show each.
type Shown<'a> = BTreeMap<&'a str, Vec<&'a str>>;

// unsu text, both
const STRAY: &str = "this server joins no Raft group: the servers alive in its LAN pool are not all of one. Stop every server of the group that does not belong here, and this server joins by itself. Before that, check that it is not the one with your data; the servers that formed a group logged `new Raft group` or `Found expected number of peers, attempting bootstrap` then";
const NOT_SHOWN: &str = "this server joins no Raft group: none of the servers alive in its LAN pool is of the group of the leader that reaches it. Check that both join the same LAN pool (`retry_join`, `encrypt`, port 8301)";

/// What the alive unsu servers of `dc` among `members` show. Zeros are a group too: which one,
/// nobody can tell.
fn shown<'a>(members: &'a [MemberView], dc: &str) -> Shown<'a> {
    let mut shown = Shown::new();
    for m in members.iter().filter(|m| m.status == MemberStatus::Alive) {
        if let Some(ServerMember::Unsu { .. }) = server_member(m, dc)
            && let Some(tag) = m.tags.get(GROUP_TAG)
        {
            shown.entry(tag).or_default().push(&m.name);
        }
    }
    shown
}

/// `shown` for the log, by ID and name: which group is the stray's, only the servers' logs tell.
fn listing(shown: &Shown<'_>) -> String {
    let groups = shown.iter().map(|(tag, who)| {
        let names: BTreeSet<_> = who.iter().map(|name| format!("{name:?}")).collect();
        format!("{} ({tag})", Vec::from_iter(names).join(", "))
    });
    groups.collect::<Vec<_>>().join("; ")
}

/// Whether a joining server may follow a leader with the group tag `sender` while its pool shows
/// `shown` (ruling M4d-Q119): only a group that an alive server shows, so none before the pool has
/// any (this node ID may still be in the membership of any group), and only while no other one is
/// there. But a leader without an ID need not show in the pool yet, and may have one ID beside it:
/// a stray has its own from the first moment, so this is a group that forms or lost its ID, and
/// may need this server's vote.
fn may_follow(sender: &str, shown: &Shown<'_>) -> bool {
    let others = shown.keys().filter(|tag| **tag != sender).count();
    if sender == UNSET {
        others <= 1
    } else {
        others == 0 && shown.contains_key(sender)
    }
}

/// When to look again at a member whose tag names another group but is not [`SETTLED`].
pub(crate) const LOOK_AGAIN: Duration = Duration::from_secs(6);

/// What a server makes of the groups in its LAN pool (ruling M4d-Q97).
#[derive(Debug, Default)]
pub(crate) struct Groups {
    /// Its own group's ID.
    pub(crate) own: Option<[u8; GROUP_LEN]>,
    /// The names of the members that have shown another one for [`SETTLED`].
    pub(crate) strangers: BTreeSet<String>,
}

impl Groups {
    /// Whether `m` belongs to another group, so that it stands for no server of this one.
    pub(crate) fn stranger(&self, m: &MemberView) -> bool {
        self.strangers.contains(&m.name)
    }

    /// Whether a member with `tag` names another group now, be it for a moment. Never when one of
    /// the two IDs is unknown.
    pub(crate) fn other(&self, tag: GroupTag) -> bool {
        matches!((self.own, tag), (Some(own), GroupTag::Id(id)) if id != own)
    }
}

impl Server {
    /// The groups as `members`, the LAN pool now, show them. Each call is one look at the tags;
    /// the health loop makes one every tick, on every server.
    pub(crate) fn groups(&self, members: &[MemberView]) -> Groups {
        let mut groups = Groups {
            own: self.group(),
            strangers: BTreeSet::new(),
        };
        let dc = &self.0.config.datacenter;
        let others = members.iter().filter(|m| {
            matches!(server_member(m, dc), Some(ServerMember::Unsu { group, .. }) if groups.other(group))
        });
        let others: BTreeSet<&str> = others.map(|m| m.name.as_str()).collect();
        let now = self.0.clock.monotonic();
        let mut since = (self.0.strangers.lock()).unwrap_or_else(PoisonError::into_inner);
        since.retain(|name, _| others.contains(name.as_str()));
        for name in others {
            let first = *since.entry(name.to_owned()).or_insert(now);
            if now.saturating_sub(first) >= SETTLED {
                groups.strangers.insert(name.to_owned());
            }
        }
        groups
    }

    /// Makes `lan` the pool that [`Server::may_join`] looks at.
    pub(crate) fn look_at(&self, lan: &Arc<dyn Members>) {
        if let Some(joining) = &self.0.joining {
            let _ = joining.lan.set(Arc::downgrade(lan));
        }
    }

    /// Whether this server, which has no ID and is no voter, may serve a frame from `peer` that
    /// carried `theirs` (ruling M4d-Q119), by what its LAN pool shows ([`may_follow`]). A stray's
    /// leader usually reaches a joining server before its own does, and what clients write through
    /// it is then acknowledged and lost. Also with Raft data: the first heartbeat leaves a vote,
    /// long before the ID is known.
    pub(crate) fn may_join(&self, theirs: Option<[u8; GROUP_LEN]>, peer: SocketAddr) -> bool {
        let Some(joining) = &self.0.joining else {
            return true;
        };
        let lan = joining.lan.get().and_then(Weak::upgrade);
        let members = lan.map(|lan| lan.members()).unwrap_or_default();
        let shown = shown(&members, &self.0.config.datacenter);
        let sender = theirs.map_or_else(|| UNSET.to_owned(), |id| group_hex(&id));
        let now = self.0.clock.monotonic();
        let mut seen = joining.seen.lock().unwrap_or_else(PoisonError::into_inner);
        if !shown.keys().eq(&seen.tags) {
            seen.tags = shown.keys().map(|tag| (*tag).to_owned()).collect();
            seen.since = None;
        }
        let same = now.saturating_sub(*seen.since.get_or_insert(now));
        if may_follow(&sender, &shown) {
            return sender == UNSET || same >= SAME;
        }
        let text = if sender == UNSET || shown.contains_key(&*sender) {
            STRAY
        } else {
            NOT_SHOWN
        };
        let new = Refused {
            first: now,
            last: now,
            told: false,
        };
        let refused = seen.refused.entry(text).or_insert(new);
        // The longest wait between two vote requests of one openraft candidate: its lease, its
        // timeout, and twice the longest one when another has the longer log.
        let pause = 4 * unsu_config::raft_timings(&self.0.config).0.election_max_ms;
        if now.saturating_sub(refused.last) >= Duration::from_millis(pause) {
            (refused.first, refused.told) = (now, false);
        }
        refused.last = now;
        // Not at once: a group that is just named shows two tags for a moment, and a server that
        // leaves is gone from the pool before its last frame.
        if now.saturating_sub(refused.first) >= SETTLED
            && !std::mem::replace(&mut refused.told, true)
        {
            error!(groups = %listing(&shown), %sender, %peer, "{text}");
        }
        false
    }

    /// Whether the member `name` of `members` may be forced out of the LAN pool: only one that
    /// shows this server's own ID. The pool is shared, and a leave takes a server out of the Raft
    /// of its own group without any guard.
    pub(crate) fn may_force_out(&self, members: &[MemberView], name: &str) -> bool {
        let tag = members
            .iter()
            .find(|m| m.name == name)
            .and_then(GroupTag::of);
        self.group()
            .is_some_and(|own| tag == Some(GroupTag::Id(own)))
    }
}

/// Whether a leader without an ID may name its group now (ruling M4d-Q95).
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Naming {
    /// Propose an ID; without proof only once this was the answer for [`QUIET`].
    Propose,
    /// Not yet: the members that carry an ID, with it.
    Lost(String),
    /// Not yet: the members not seen alive.
    Wait(String),
}

/// The unsu servers of `dc` among `members` with node ID `id`, and their group tags.
fn servers_of<'a>(
    id: u128,
    members: &'a [MemberView],
    dc: &'a str,
) -> impl Iterator<Item = (&'a MemberView, GroupTag)> {
    members
        .iter()
        .filter_map(move |m| match server_member(m, dc) {
            Some(ServerMember::Unsu { id: i, group, .. }) if i == id => Some((m, group)),
            _ => None,
        })
}

/// The members of the membership `nodes`, but for `me`, that carry an ID, with it; empty when
/// none does. In whatever state: one that failed has the ID too.
fn carriers(
    me: u128,
    nodes: &BTreeMap<u128, BasicNode>,
    members: &[MemberView],
    dc: &str,
) -> String {
    let others = nodes.keys().filter(|id| **id != me);
    let carry = others.flat_map(|id| servers_of(*id, members, dc));
    let named = carry.filter_map(|(m, group)| match group {
        GroupTag::Id(id) => Some(format!("{:?} ({})", m.name, group_hex(&id))),
        GroupTag::Absent | GroupTag::Unset => None,
    });
    named.collect::<Vec<_>>().join(", ")
}

/// Whether the leader `me` of the group of `nodes`, which knows no ID, may name it, by what
/// `members` show (ruling M4d-Q95). With `proof`, the log's ([`Server::group_open`]), at once.
/// Without, a member that carries an ID is waited for, not believed: rebuilt under its old node
/// ID with `bootstrap = true`, it carries the ID of a group of its own. So is one that is not
/// seen alive.
pub(crate) fn name_group(
    proof: bool,
    me: u128,
    nodes: &BTreeMap<u128, BasicNode>,
    members: &[MemberView],
    dc: &str,
) -> Naming {
    if proof {
        return Naming::Propose;
    }
    let carriers = carriers(me, nodes, members, dc);
    if !carriers.is_empty() {
        return Naming::Lost(carriers);
    }
    let alive = |id| servers_of(id, members, dc).any(|(m, _)| m.status == MemberStatus::Alive);
    let missing = nodes.iter().filter(|(id, _)| **id != me && !alive(**id));
    let missing = missing.map(|(id, node)| {
        let known = servers_of(*id, members, dc).next();
        format!("{:?}", known.map_or(&node.addr, |(m, _)| &m.name))
    });
    let missing = missing.collect::<Vec<_>>().join(", ");
    if missing.is_empty() {
        Naming::Propose
    } else {
        Naming::Wait(missing)
    }
}

/// The leader subsystem `group-naming` (ruling M4d-Q95): each second until the group's ID is
/// known and, while the log proves that the group has none, until a `Group` entry is applied. The
/// founder of a group proposes its own ID too, so that the log always holds it.
pub(crate) async fn run_naming(
    server: Server,
    lan: Arc<dyn Members>,
    clock: Arc<dyn Clock>,
    stop: CancellationToken,
) {
    let dc = server.0.config.datacenter.clone();
    let naming = async {
        let (mut waited, mut refused) = (false, false);
        let (mut quiet, mut lost): (Option<Duration>, Option<Duration>) = (None, None);
        loop {
            // ruling: M4d-Q82: before what it reads.
            server.unpaused().await;
            let proof = server.group_open();
            if !proof && server.group().is_some() {
                return;
            }
            let (me, nodes) = server.nodes();
            let members = lan.members();
            let now = clock.monotonic();
            match name_group(proof, me, &nodes, &members, &dc) {
                Naming::Propose
                    if proof || now.saturating_sub(*quiet.get_or_insert(now)) >= QUIET =>
                {
                    // Applied, it names the group. One that timed out may still be.
                    let id = server.0.group.proposal(&*server.0.rng);
                    match server.propose_group(id).await {
                        Ok(_) => refused = false,
                        // Once: a leader without a quorum fails every time.
                        Err(e) if !std::mem::replace(&mut refused, true) => {
                            warn!(error = ?logged(&e.to_string()), "Raft group ID not proposed"); // unsu text
                        }
                        Err(_) => {}
                    }
                }
                Naming::Propose => {}
                Naming::Wait(who) => {
                    quiet = None;
                    if !std::mem::replace(&mut waited, true) {
                        warn!("Raft group ID not set: waiting for {who}"); // unsu text
                    }
                }
                Naming::Lost(who) => {
                    quiet = None;
                    if lost.is_none_or(|at| now.saturating_sub(at) >= LOST_EVERY) {
                        lost = Some(now);
                        // unsu text
                        error!(others = %who, "this server lost its Raft group ID, and others in the group have theirs: transfer leadership, or stop this server until another one leads");
                    }
                }
            }
            clock.sleep(EVERY).await;
        }
    };
    stop.run_until_cancelled(naming).await;
}

/// Announces [`Server::group_tag`] in the LAN pool, when Raft's membership or applied index
/// changes and each second, until the ID is announced and stored; an ID whose write failed is
/// written again each second (rulings M4d-Q95, Q97).
pub(crate) async fn announce<T: Transport>(
    server: Server,
    lan: Arc<Pool<T>>,
    clock: Arc<dyn Clock>,
    stop: CancellationToken,
) {
    let announcing = async {
        let mut metrics = server.metrics();
        let mut refused = false;
        loop {
            let seen = metrics.borrow_and_update().clone();
            // The first failure is logged (`GroupFile::keep`).
            let _ = server.0.group.store();
            // Read before the tag: an ID that comes while the tag is asked for is not in it.
            let stored = server.0.group.stored();
            let mut tags = lan.local_member().tags;
            let announced = tags.remove(GROUP_TAG);
            // A Raft that stopped changes nothing: the tag stays.
            let tag = server
                .group_tag()
                .await
                .unwrap_or_else(|_| announced.clone());
            if tag != announced {
                tags.extend(tag.map(|t| (GROUP_TAG.to_owned(), t)));
                if let Err(e) = lan.set_tags(tags).await
                    && !std::mem::replace(&mut refused, true)
                {
                    error!(error = %e, "Raft group ID not announced"); // unsu text
                }
            } else if stored {
                return;
            }
            // Not at each report: `group_tag` causes one, and the loop would never rest.
            let changed = metrics.wait_for(|m| {
                m.membership_config != seen.membership_config || m.last_applied != seen.last_applied
            });
            tokio::select! {
                true = async { changed.await.is_ok() } => {}
                () = clock.sleep(EVERY) => {}
            }
        }
    };
    stop.run_until_cancelled(announcing).await;
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test-only

    use std::collections::BTreeSet;
    use std::os::unix::fs::PermissionsExt as _;

    use kiyome_gossip::{PoolError, Vsn};
    use kiyome_raft::openraft::raft::AppendEntriesRequest;
    use kiyome_raft::openraft::{CommittedLeaderId, Entry, EntryPayload, LogId, ServerState};
    use kiyome_testkit::SeededRng;

    use super::*;
    use crate::raft::set_sync_dir_fails;
    use crate::support::capture::Logs;
    use crate::support::{Cluster, Opts, SimClock, kv_set, node_id, sim, wait_until, within};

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
        // ruling: M4d-Q95 (a): a start that died left the file.
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("group"), "a1".repeat(16)).unwrap();
        let rng = SeededRng::new(1);
        let g = GroupFile::open(dir.path()).unwrap();
        // Known: refused, and the file stays.
        assert!(g.create(&rng).is_err());
        assert_eq!(text(dir.path()), Some("a1".repeat(16)));
        let g = GroupFile::unknown(dir.path());
        assert_eq!((g.group().get(), g.stored()), (None, false));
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

    const ME: u128 = 1;

    /// Unsu server `s<id>` of `dc1` in `status`, whose `unsu_group` tag is `tag`.
    fn view(id: u128, status: MemberStatus, tag: Option<String>) -> MemberView {
        let mut tags = BTreeMap::from(
            [
                ("role", "consul"),
                ("dc", "dc1"),
                ("port", "8300"),
                ("unsu", "0.1.0"),
            ]
            .map(|(k, v)| (k.to_owned(), v.to_owned())),
        );
        tags.insert("id".into(), uuid::Uuid::from_u128(id).to_string());
        tags.extend(tag.map(|t| (GROUP_TAG.to_owned(), t)));
        MemberView {
            name: format!("s{}", id & 0xff),
            addr: "192.0.2.1:8301".parse().unwrap(),
            tags,
            status,
            vsn: Vsn([1, 5, 2, 2, 5, 4]),
        }
    }

    fn alive(id: u128, tag: Option<String>) -> MemberView {
        view(id, MemberStatus::Alive, tag)
    }

    // req: RFT-004
    #[test]
    fn the_alive_servers_show_the_groups() {
        // ruling: M4d-Q119: neither a server that failed or left nor one that joins, nor a server
        // of another datacenter, a Go server or a client agent.
        let (a, b) = (group_hex(&A), group_hex(&B));
        let mut other_dc = alive(6, Some(b.clone()));
        other_dc.tags.insert("dc".into(), "dc2".into());
        let mut go = alive(7, Some(b.clone()));
        go.tags.remove("unsu");
        let mut client = alive(8, Some(b.clone()));
        client.tags.insert("role".into(), "node".into());
        let members = [
            alive(1, None),
            alive(3, Some(a.clone())),
            alive(2, Some(a.clone())),
            view(4, MemberStatus::Failed, Some(b.clone())),
            view(5, MemberStatus::Left, Some(b.clone())),
            other_dc,
            go,
            client,
            alive(9, Some(UNSET.into())),
            alive(10, Some("no ID".into())),
        ];
        let want = BTreeMap::from([(UNSET, vec!["s9"]), (&*a, vec!["s3", "s2"])]);
        assert_eq!(shown(&members, "dc1"), want);
        assert_eq!(
            listing(&want),
            format!("\"s9\" ({UNSET}); \"s2\", \"s3\" ({a})")
        );
    }

    // req: RFT-004
    #[test]
    fn a_joiner_follows_the_one_group_there_is() {
        // ruling: M4d-Q119.
        let (a, b) = (&*group_hex(&A), &*group_hex(&B));
        for (shown, follows) in [
            // A leader without an ID forms its group, or lost the ID.
            (&[][..], [false, false, true]),
            (&[a], [true, false, true]),
            (&[UNSET], [false, false, true]),
            (&[a, b], [false; 3]),
            (&[a, UNSET], [false, false, true]),
            (&[a, b, UNSET], [false; 3]),
        ] {
            let pool = shown.iter().map(|tag| (*tag, vec!["s1"])).collect();
            let got = [a, b, UNSET].map(|sender| may_follow(sender, &pool));
            assert_eq!(got, follows, "{shown:?}");
        }
    }

    /// What server 1 does, in a membership of 1, 2 and 3.
    fn naming(proof: bool, members: &[MemberView]) -> Naming {
        let nodes = (1..=3).map(|i| (i, BasicNode::new(format!("192.0.2.{i}:8300"))));
        name_group(proof, ME, &nodes.collect(), members, "dc1")
    }

    /// Whom server 1 waits for.
    fn waits(members: &[MemberView]) -> String {
        match naming(false, members) {
            Naming::Lost(who) | Naming::Wait(who) => who,
            Naming::Propose => String::new(),
        }
    }

    // req: RFT-004
    #[test]
    fn a_log_that_proves_no_id_is_named_at_once() {
        // ruling: M4d-Q95: nobody is waited for, not even a member that carries an ID.
        assert_eq!(naming(true, &[]), Naming::Propose);
        let rebuilt = [alive(2, Some(group_hex(&B)))];
        assert_eq!(naming(true, &rebuilt), Naming::Propose);
        // On a cluster: one member is missing in gossip.
        with_naming(false, vec![], async |c, lan, s| {
            let others = c.all().into_iter().map(|i| node_id(i, 3));
            let seen = others.filter(|id| *id != s.metrics().borrow().id).take(1);
            lan.set(seen.map(|id| alive(id, None)).collect());
            within(Duration::from_secs(1), "the ID", || {
                c.all()
                    .iter()
                    .all(|i| c.server(*i).unwrap().group().is_some())
            })
            .await?;
            assert_eq!(s.group(), Some(s.0.group.proposal(&*s.0.rng)));
            assert!(!s.group_open());
            Ok(())
        });
    }

    // req: RFT-004
    #[test]
    fn a_tag_never_names_the_group() {
        // ruling: M4d-Q95: whoever carries it.
        for id in [2, 3] {
            let mut members = [alive(2, None), alive(3, Some(UNSET.into()))];
            members[id - 2] = alive(id as u128, Some(group_hex(&B)));
            let who = waits(&members);
            assert!(who.contains(&format!("s{id}")), "{who}");
            assert!(who.contains(&group_hex(&B)), "{who}");
        }
        // One that is in no way part of the group says nothing about it.
        let members = [
            alive(2, None),
            alive(3, None),
            alive(9, Some(group_hex(&B))),
        ];
        assert_eq!(naming(false, &members), Naming::Propose);
    }

    // req: RFT-004
    #[test]
    fn a_rebuilt_member_does_not_name_the_group() {
        // ruling: M4d-Q95: rebuilt with its old node ID and `bootstrap = true`, it is in the
        // membership and carries the ID of its own new group.
        let logs = with_naming(true, vec![], async |c, lan, s| {
            let others = c.all().into_iter().map(|i| node_id(i, 3));
            let others = others.filter(|id| *id != s.metrics().borrow().id);
            let mut members: Vec<_> = others.map(|id| alive(id, None)).collect();
            members[1] = alive(node_of(&members[1]), Some(group_hex(&B)));
            lan.set(members);
            tokio::time::sleep(Duration::from_secs(150)).await;
            assert_eq!(s.group(), None);
            Ok(())
        });
        // At 0 s, 60 s and 120 s.
        let lines = logs.lines();
        let lost: Vec<_> = lines
            .iter()
            .filter(|l| {
                l.contains(
                    "this server lost its Raft group ID, and others in the group have theirs: \
                     transfer leadership, or stop this server until another one leads",
                )
            })
            .collect();
        assert_eq!(lost.len(), 3, "{lines:?}");
        assert!(lost.iter().all(|l| l.contains(&group_hex(&B))), "{lost:?}");
    }

    fn node_of(m: &MemberView) -> u128 {
        uuid::Uuid::parse_str(&m.tags["id"]).unwrap().as_u128()
    }

    // req: RFT-004
    #[test]
    fn naming_waits_for_every_member_without_proof() {
        // ruling: M4d-Q95.
        assert_eq!(
            naming(false, &[alive(2, None), alive(3, Some(UNSET.into()))]),
            Naming::Propose
        );
        // Unknown to the pool: named by its address.
        let who = waits(&[alive(2, None)]);
        assert!(
            who.contains("192.0.2.3:8300") && !who.contains("s2"),
            "{who}"
        );
        for status in [
            MemberStatus::Failed,
            MemberStatus::Left,
            MemberStatus::Leaving,
        ] {
            let who = waits(&[alive(2, None), view(3, status, None)]);
            assert!(who.contains("s3") && !who.contains("s2"), "{who}");
        }
        let malformed = [alive(2, None), alive(3, Some("nope".into()))];
        assert_ne!(naming(false, &malformed), Naming::Propose);
        // One that failed and carried an ID counts as one that has it.
        let failed = view(3, MemberStatus::Failed, Some(group_hex(&B)));
        assert!(waits(&[alive(2, None), failed]).contains(&group_hex(&B)));

        let logs = with_naming(true, vec![], async |c, lan, s| {
            let others = c.all().into_iter().map(|i| node_id(i, 3));
            let others = others.filter(|id| *id != s.metrics().borrow().id);
            let all: Vec<_> = others.map(|id| alive(id, None)).collect();
            lan.set(all[..1].to_vec());
            tokio::time::sleep(Duration::from_secs(100)).await;
            assert_eq!(s.group(), None);
            // 30 s in one piece.
            lan.set(all.clone());
            tokio::time::sleep(Duration::from_secs(20)).await;
            lan.set(all[..1].to_vec());
            tokio::time::sleep(Duration::from_secs(2)).await;
            lan.set(all);
            tokio::time::sleep(Duration::from_secs(29)).await;
            assert_eq!(s.group(), None);
            within(Duration::from_secs(4), "the ID", || s.group().is_some()).await
        });
        let lines = logs.lines();
        let waiting = |l: &&String| l.contains("Raft group ID not set: waiting for");
        assert_eq!(lines.iter().filter(waiting).count(), 1, "{lines:?}");
    }

    // req: RFT-004
    #[test]
    fn a_timed_out_proposal_is_repeated_with_the_same_id() {
        // ruling: M4d-Q95: the first one may still commit.
        let logs = with_naming(false, vec![], async |c, _, s| {
            let id = s.0.group.proposal(&*s.0.rng);
            let leader = c.leader(&c.all()).unwrap();
            // Without a quorum the leader stays leader for 30 s, and keeps what it appended.
            for i in c.all().into_iter().filter(|i| *i != leader) {
                c.crash(i);
            }
            let last = || s.metrics().borrow().last_log_index.unwrap();
            tokio::time::sleep(Duration::from_secs(1)).await;
            let first = last();
            tokio::time::sleep(Duration::from_secs(10)).await;
            assert!(last() >= first + 2);
            assert_eq!(s.group(), None);
            for i in c.all().into_iter().filter(|i| *i != leader) {
                c.restart(i);
            }
            c.started().await?;
            wait_until("the ID", || {
                c.all()
                    .iter()
                    .all(|i| c.server(*i).unwrap().group() == Some(id))
            })
            .await?;
            // Every one of them is applied.
            c.propose(&c.all(), kv_set("k", b"v".to_vec())).await?;
            c.converged(&c.all()).await?;
            Ok(())
        });
        let lines = logs.lines();
        let count = |text: &str| lines.iter().filter(|l| l.contains(text)).count();
        assert_eq!(count("Raft group ID not proposed"), 1, "{lines:?}");
        assert_eq!(count("differs"), 0, "{lines:?}");
    }

    /// `run_naming` on `s` whenever it leads, as the leader's subsystem.
    async fn name_while_leading(s: Server) {
        let mut leads = s.leadership();
        while leads.wait_for(Option::is_some).await.is_ok() {
            let naming = run_naming(
                s.clone(),
                Arc::new(Fake::default()),
                Arc::new(SimClock::new(0)),
                CancellationToken::new(),
            );
            tokio::select! {
                () = naming => return,
                _ = leads.wait_for(Option::is_none) => {}
            }
        }
    }

    // req: RFT-004
    #[test]
    fn a_leader_that_stepped_down_before_it_named_the_group_leaves_one_name() {
        // ruling: M8-Q27: its proposals are in its log only, and the next leader may be another one.
        // The voters that come back give no vote for a lease, 2 s times the multiplier, and an
        // election begins up to as long after it.
        for (multiplier, steps_down, elects) in [(1, 8, 7), (5, 40, 35)] {
            let (steps_down, elects) =
                (Duration::from_secs(steps_down), Duration::from_secs(elects));
            let mut sim = sim(300);
            let opts = Opts {
                performance: format!("raft_multiplier = {multiplier}"),
                propose_timeout: Some(Duration::from_secs(1)),
                ..Opts::default()
            };
            let c = Cluster::start(&mut sim, 3, &opts);
            let cc = c.clone();
            sim.client("test", async move {
                c.started().await?;
                let old = c.wait_leader(&c.all()).await?;
                let others: Vec<_> = c.all().into_iter().filter(|i| *i != old).collect();
                for i in &others {
                    c.crash(*i);
                }
                let s = c.server(old).unwrap();
                let last = || s.metrics().borrow().last_log_index.unwrap();
                tokio::time::sleep(Duration::from_millis(100)).await;
                let before = last();
                tokio::spawn(name_while_leading(s.clone()));
                let leads = || s.metrics().borrow().state == ServerState::Leader;
                within(steps_down, "the step-down", || !leads()).await?;
                assert!(last() > before);
                for i in &others {
                    c.restart(*i);
                }
                c.started().await?;
                for i in &others {
                    tokio::spawn(name_while_leading(c.server(*i).unwrap()));
                }
                let ids = || c.all().into_iter().map(|i| c.server(i).unwrap().group());
                within(elects, "the ID", || ids().all(|id| id.is_some())).await?;
                let ids: BTreeSet<_> = ids().collect();
                assert_eq!(ids.len(), 1, "{ids:?}");
                c.propose(&c.all(), kv_set("k", b"v".to_vec())).await?;
                c.converged(&c.all()).await?;
                Ok(())
            });
            let logs = Logs::default();
            tracing::subscriber::with_default(logs.clone(), || cc.run(&mut sim));
            let lines = logs.lines();
            assert!(!lines.iter().any(|l| l.contains("differs")), "{lines:?}");
        }
    }

    // req: RFT-004
    #[test]
    fn a_learner_without_an_id_is_not_marked() {
        // ruling: M4d-Q97.
        let mut sim = sim(60);
        let opts = Opts {
            no_bootstrap: true,
            ..Opts::default()
        };
        let c = Cluster::start(&mut sim, 1, &opts);
        sim.client("test", async move {
            c.started().await?;
            let s = c.server(1).unwrap();
            let me = s.metrics().borrow().id;
            // Nothing in Raft: it may be joining.
            assert_eq!(s.group_tag().await?, None);
            let nodes = [7, 8, me].map(|id| (id, BasicNode::new("s1:8300")));
            for (index, voter) in [(0, false), (1, true)] {
                let voters = [7, 8].into_iter().chain(voter.then_some(me)).collect();
                let members = Membership::new(vec![voters], BTreeMap::from(nodes.clone()));
                let log_id = |index| LogId::new(CommittedLeaderId::new(5, 7), index);
                let append = AppendEntriesRequest {
                    vote: Vote::new_committed(5, 7),
                    prev_log_id: (index > 0).then(|| log_id(index - 1)),
                    entries: vec![Entry {
                        log_id: log_id(index),
                        payload: EntryPayload::Membership(members),
                    }],
                    leader_commit: None,
                };
                s.0.raft.append_entries(append).await?;
                let tag = s.group_tag().await?;
                assert_eq!(tag, voter.then(|| "0".repeat(32)));
            }
            assert!(s.0.group.keep(A));
            assert_eq!(s.group_tag().await?, Some(group_hex(&A)));
            Ok(())
        });
        sim.run().unwrap();
    }

    /// The pool of the leader: its members, as the test sets them.
    #[derive(Default)]
    struct Fake(Mutex<Vec<MemberView>>);

    impl Fake {
        fn set(&self, members: Vec<MemberView>) {
            *self.0.lock().unwrap() = members;
        }
    }

    impl Members for Fake {
        fn members(&self) -> Vec<MemberView> {
            self.0.lock().unwrap().clone()
        }

        fn local_name(&self) -> String {
            "s1".into()
        }

        fn user_event(&self, _: &str, _: &[u8]) -> Result<(), PoolError> {
            Ok(())
        }

        fn force_leave<'a>(
            &'a self,
            _: &'a str,
        ) -> std::pin::Pin<Box<dyn Future<Output = Result<(), PoolError>> + Send + 'a>> {
            Box::pin(std::future::ready(Ok(())))
        }
    }

    /// Runs `test` beside the naming of the leader of three servers without an ID, over a pool of
    /// `members`; with `purged`, no log proves that the group was never named.
    fn with_naming(
        purged: bool,
        members: Vec<MemberView>,
        test: impl AsyncFnOnce(Cluster, Arc<Fake>, Server) -> crate::support::Result + 'static,
    ) -> Logs {
        let mut sim = sim(300);
        let opts = Opts {
            hcl: "raft_snapshot_threshold = 10\nraft_trailing_logs = 0".into(),
            // Only the first leader names here, so it has to stay leader without a quorum: 30 s.
            performance: "raft_multiplier = 5".into(),
            propose_timeout: Some(Duration::from_secs(1)),
            ..Opts::default()
        };
        let c = Cluster::start(&mut sim, 3, &opts);
        let cc = c.clone();
        sim.client("test", async move {
            c.started().await?;
            let l = c.wait_leader(&c.all()).await?;
            if purged {
                c.purge(&c.all()).await?;
            }
            let s = c.server(l).unwrap();
            assert_eq!((s.group(), s.group_open()), (None, !purged));
            let lan = Arc::new(Fake(Mutex::new(members)));
            let stop = CancellationToken::new();
            let clock = Arc::new(SimClock::new(0));
            let run = run_naming(s.clone(), Arc::clone(&lan) as _, clock, stop.clone());
            let run = tokio::spawn(run);
            test(c, lan, s).await?;
            stop.cancel();
            Ok(run.await?)
        });
        let logs = Logs::default();
        tracing::subscriber::with_default(logs.clone(), || cc.run(&mut sim));
        logs
    }
}
