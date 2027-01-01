//! The gossip pools as the agent's routes show them (http-api.md §7.6, §9.13, §9.26).

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::pin::Pin;
use std::sync::{Arc, Weak};
use std::time::Duration;

use kiyome_gossip::{
    Coordinate, JoinError, KeyOp, KeyReport, MemberStatus, Pool, PoolError, SerfError, SerfMember,
    Transport, Vsn,
};
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::sync::broadcast;
use unsu_structs::AgentMember;

use crate::endpoints::{compile, evaluation_ends, keep};
use crate::gossip::{GossipEvent, Membership};
use crate::offload::{Kind, Permit, offload_on};

type Keys<'a> = Pin<Box<dyn Future<Output = Result<KeyReport, PoolError>> + Send + 'a>>;
type Done<'a> = Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>>;

/// A pool, whatever its transport.
pub(crate) trait View: Send + Sync {
    fn members(&self) -> Vec<SerfMember>;
    fn own(&self) -> AgentMember;
    fn coordinate(&self) -> Coordinate;
    fn is_encrypted(&self) -> bool;
    fn join(&self, address: String) -> Done<'_>;
    fn force_leave<'a>(&'a self, node: &'a str, prune: bool) -> Done<'a>;
    fn key_op(&self, op: KeyOp, relay: u8) -> Keys<'_>;
}

impl<T: Transport> View for Pool<T> {
    fn members(&self) -> Vec<SerfMember> {
        Pool::members(self)
    }

    fn own(&self) -> AgentMember {
        agent_member(self.local_member())
    }

    fn coordinate(&self) -> Coordinate {
        Pool::coordinate(self)
    }

    fn is_encrypted(&self) -> bool {
        !self.keyring().list().is_empty()
    }

    fn join(&self, address: String) -> Done<'_> {
        Box::pin(async move {
            let joined = Pool::join(self, &[address]).await;
            joined.map(drop).map_err(|e| join_error(&e))
        })
    }

    fn force_leave<'a>(&'a self, node: &'a str, prune: bool) -> Done<'a> {
        Box::pin(async move {
            match Pool::force_leave(self, node, prune).await {
                // It would say at once that it lives: a 200 as recorded (`e2routes-1.txt`).
                Ok(()) | Err(PoolError::Serf(SerfError::ForceLeaveSelf)) => Ok(()),
                Err(e) => Err(e.to_string()),
            }
        })
    }

    fn key_op(&self, op: KeyOp, relay: u8) -> Keys<'_> {
        Box::pin(Pool::key_op(self, op, relay, None))
    }
}

/// The text of a join that failed (agent-operations.md §3; `fixtures/server/m13/logs/e2routes-1.txt`).
fn join_error(e: &JoinError) -> String {
    let JoinError::NoneSucceeded(failed) = e else {
        return e.to_string();
    };
    let plural = if failed.len() == 1 { "" } else { "s" };
    let mut text = format!("{} error{plural} occurred:", failed.len());
    for (address, why) in failed {
        // Without the number of the system's error.
        let why = why.split(" (os error").next().unwrap_or_default();
        let _ = match why
            .strip_prefix("resolve ")
            .and_then(|w| w.split_once(": "))
        {
            Some((host, why)) => {
                let is_unknown = why.ends_with("Name or service not known")
                    || why.ends_with("Name does not resolve");
                let why = if is_unknown { "no such host" } else { why };
                write!(
                    text,
                    "\n\t* failed to resolve {address}: lookup {host}: {why}"
                )
            }
            None if why == "Connection refused" => write!(
                text,
                "\n\t* failed to join {address}: dial tcp {address}: connect: connection refused"
            ),
            None => write!(text, "\n\t* failed to join {address}: {why}"),
        };
    }
    text.push_str("\n\n");
    text
}

/// A group of `Stats` in `/v1/agent/self`.
type Stats = BTreeMap<&'static str, String>;

/// The most time for a join that is asked for (unsu value).
const JOIN: Duration = Duration::from_secs(30);

/// Why nothing can be asked of a pool. unsu text
pub(crate) const NO_POOL: &str = "unsu: this agent has no such gossip pool";

/// What `/v1/agent/self` shows of the pools; `None` where this server has none, or no longer.
pub struct Own {
    /// This server in the LAN pool.
    pub member: Option<AgentMember>,
    /// Its coordinate there.
    pub coordinate: Option<Coordinate>,
    /// The group `serf_lan` (http-api.md §7.6).
    pub serf_lan: Option<Stats>,
    /// The group `serf_wan`.
    pub serf_wan: Option<Stats>,
}

/// The gossip pools as the agent's routes show them. Keeps neither alive: they must be the last to
/// stop (ruling M4d-Q31). The default has none.
#[derive(Clone, Default)]
pub struct Gossip {
    lan: Option<Weak<dyn View>>,
    wan: Option<Weak<dyn View>>,
    events: Option<broadcast::WeakSender<GossipEvent>>,
}

impl Gossip {
    /// The view of the pools of `membership`.
    #[must_use]
    pub fn new<T: Transport>(membership: &Membership<T>) -> Self {
        let weak = |pool: &Arc<Pool<T>>| -> Weak<dyn View> {
            let pool: Weak<Pool<T>> = Arc::downgrade(pool);
            pool
        };
        Self {
            lan: Some(weak(membership.lan())),
            wan: membership.wan().map(weak),
            events: Some(membership.weak_events()),
        }
    }

    /// The events of the LAN pool from now on, while it runs.
    #[must_use]
    pub fn events(&self) -> Option<broadcast::Receiver<GossipEvent>> {
        Some(self.events.as_ref()?.upgrade()?.subscribe())
    }

    /// To be held over an `await` only by who ends before the pools do, as the requests of the HTTP API: a
    /// pool that is shared at its shutdown is not waited for.
    pub(crate) fn pool(&self, wan: bool) -> Option<Arc<dyn View>> {
        let pool = if wan { &self.wan } else { &self.lan };
        pool.as_ref()?.upgrade()
    }

    /// The members of the LAN pool, or with `wan` of the WAN pool, that pass `filter`, by name.
    /// `None`: this server has no such pool, or no longer. The pool can have any number of them, so
    /// they are copied under the permit, which goes on with the list: whoever waits has no copy.
    ///
    /// # Errors
    /// The refusal of `filter` (http-api.md §7.6).
    pub async fn members(
        &self,
        wan: bool,
        filter: &str,
    ) -> Result<(Option<Vec<AgentMember>>, Permit), String> {
        filtered(filter, true, || {
            let members = self.pool(wan)?.members();
            Some(members.into_iter().map(agent_member))
        })
        .await
    }

    /// Joins the LAN pool, or with `wan` the WAN pool, through `address`, `[name/]host[:port]`. It ends after
    /// [`JOIN`], the wait for other joins of the pool included: the pool takes the addresses of a name one after
    /// the other, up to 10 s each, and lets no other join run meanwhile.
    ///
    /// # Errors
    /// The text for the one who asked; also when this agent has no such pool, or no longer.
    pub async fn join(&self, wan: bool, address: &str) -> Result<(), String> {
        let pool = self.pool(wan).ok_or(NO_POOL)?;
        let alive = || {
            let members = pool.members();
            let alive = |m: &&SerfMember| m.status == MemberStatus::Alive;
            members.iter().filter(alive).count()
        };
        let before = offload_on(Kind::Long, alive).await.0;
        // What is dropped lets go of the pool.
        let joined = tokio::time::timeout(JOIN, pool.join(address.to_owned())).await;
        if let Ok(joined) = joined {
            return joined;
        }
        let found = offload_on(Kind::Long, alive).await.0.saturating_sub(before);
        // unsu text
        Err(format!(
            "unsu: the join was stopped after {} s, as it or another join waits for addresses that do not \
             answer; until then {found} more members were found",
            JOIN.as_secs()
        ))
    }

    /// Takes the failed member `node` for left; with `prune` it goes from the list at once. One that is
    /// alive comes back by itself.
    ///
    /// # Errors
    /// The text for the one who asked; also when this agent has no such pool, or no longer.
    pub async fn force_leave(&self, wan: bool, node: &str, prune: bool) -> Result<(), String> {
        let pool = self.pool(wan).ok_or(NO_POOL)?;
        let known = || pool.members().iter().any(|m| m.name == node);
        if !offload_on(Kind::Long, known).await.0 {
            // agent-operations.md §3
            return Err(format!("agent: No node found with name '{node}'"));
        }
        pool.force_leave(node, prune).await
    }

    /// How many members the LAN pool, or with `wan` the WAN pool, has in each status; `None` without such a
    /// pool.
    pub async fn statuses(&self, wan: bool) -> Option<BTreeMap<&'static str, usize>> {
        let pool = self.pool(wan)?;
        let count = || {
            // unsu names but `alive` (agent-operations.md §5)
            let mut all = BTreeMap::from(["alive", "failed", "leaving", "left"].map(|s| (s, 0)));
            for m in pool.members() {
                let name = match m.status {
                    MemberStatus::Alive => "alive",
                    MemberStatus::Failed => "failed",
                    MemberStatus::Leaving => "leaving",
                    MemberStatus::Left => "left",
                    MemberStatus::None => continue,
                };
                *all.entry(name).or_default() += 1;
            }
            all
        };
        Some(offload_on(Kind::Long, count).await.0)
    }

    /// How many members of the LAN pool are alive.
    #[must_use]
    pub fn alive(&self) -> usize {
        let members = self.pool(false).map(|pool| pool.members());
        let alive = |m: &&SerfMember| m.status == MemberStatus::Alive;
        members.iter().flatten().filter(alive).count()
    }

    /// This server in its pools, with the permit under which the pools were counted.
    pub async fn own(&self) -> (Own, Permit) {
        offload_on(Kind::Long, || {
            let lan = self.pool(false);
            Own {
                member: lan.as_ref().map(|pool| pool.own()),
                coordinate: lan.as_ref().map(|pool| pool.coordinate()),
                serf_lan: lan.as_deref().map(stats),
                serf_wan: self.pool(true).as_deref().map(stats),
            }
        })
        .await
    }
}

/// What of `all` passes `filter`, for the answers that an agent makes itself, or `None` for none.
/// Without a filter it is `long` work or not. `all` runs under the permit, which goes on with the
/// result.
///
/// # Errors
/// The refusal of `filter` (http-api.md §3.7, §7.6).
pub async fn filtered<T: DeserializeOwned + Serialize, I: IntoIterator<Item = T>>(
    filter: &str,
    long: bool,
    all: impl FnOnce() -> Option<I>,
) -> Result<(Option<Vec<T>>, Permit), String> {
    let filter = compile::<T>(filter).await.map_err(|e| e.text)?;
    let kind = if filter.is_some() {
        Kind::Filter
    } else {
        long.into()
    };
    let (kept, permit) = offload_on(kind, || {
        let Some(all) = all() else {
            return Ok(None);
        };
        let until = evaluation_ends();
        let mut kept = Vec::new();
        for item in all {
            if keep(filter.as_ref(), until, &item)? {
                kept.push(item);
            }
        }
        Ok(Some(kept))
    })
    .await;
    let kept = kept.map_err(|e: kiyome_rpc::ErrorReply| e.text)?;
    Ok((kept, permit))
}

fn stats(pool: &dyn View) -> Stats {
    let members = pool.members();
    let count = |status| {
        let with = members.iter().filter(|m| m.status == status);
        with.count().to_string()
    };
    // ruling: M5-Q82: the pools do not tell these.
    let untold = [
        "coordinate_resets",
        "event_queue",
        "event_time",
        "health_score",
        "intent_queue",
        "member_time",
        "query_queue",
        "query_time",
    ];
    let mut stats = BTreeMap::from(untold.map(|name| (name, "0".to_owned())));
    stats.extend([
        ("encrypted", pool.is_encrypted().to_string()),
        ("failed", count(MemberStatus::Failed)),
        ("left", count(MemberStatus::Left)),
        ("members", members.len().to_string()),
    ]);
    stats
}

/// `m` as `/v1/agent/members` has it (http-api.md §7.6).
#[must_use]
pub fn agent_member(m: SerfMember) -> AgentMember {
    // gossip.md §3
    let Vsn(
        [
            protocol_min,
            protocol_max,
            protocol_cur,
            delegate_min,
            delegate_max,
            delegate_cur,
        ],
    ) = m.vsn;
    AgentMember {
        addr: m.addr.ip().to_string(),
        delegate_cur,
        delegate_max,
        delegate_min,
        name: m.name,
        port: m.addr.port(),
        protocol_cur,
        protocol_max,
        protocol_min,
        // gossip.md §13.1
        status: m.status as i64,
        tags: Some(m.tags.into_iter().collect()),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::time::Duration;

    use super::*;
    use crate::offload::{all_filters, all_permits, free};

    /// Notes what was free of permits and places whenever its members were copied.
    #[derive(Default)]
    struct Noted(Mutex<Vec<(usize, usize)>>);

    impl View for Noted {
        fn members(&self) -> Vec<SerfMember> {
            self.0.lock().unwrap().push(free());
            Vec::new()
        }

        fn own(&self) -> AgentMember {
            AgentMember::default()
        }

        fn coordinate(&self) -> Coordinate {
            Coordinate {
                adjustment: 0.0,
                error: 0.0,
                height: 0.0,
                vec: Vec::new(),
            }
        }

        fn is_encrypted(&self) -> bool {
            false
        }

        fn join(&self, _: String) -> Done<'_> {
            Box::pin(std::future::ready(Ok(())))
        }

        fn force_leave<'a>(&'a self, _: &'a str, _: bool) -> Done<'a> {
            Box::pin(std::future::ready(Ok(())))
        }

        fn key_op(&self, _: KeyOp, _: u8) -> Keys<'_> {
            Box::pin(std::future::ready(Ok(KeyReport::default())))
        }
    }

    // req: API-007 (agent-operations.md §3)
    #[test]
    fn the_texts_of_a_join_that_failed() {
        let of = |failed: &[(&str, &str)]| {
            let failed = failed.iter().map(|(a, e)| ((*a).into(), (*e).into()));
            join_error(&JoinError::NoneSucceeded(failed.collect()))
        };
        assert_eq!(
            of(&[("10.92.209.11:1", "Connection refused (os error 111)")]),
            "1 error occurred:\n\t* failed to join 10.92.209.11:1: dial tcp 10.92.209.11:1: connect: \
             connection refused\n\n"
        );
        let unknown = "failed to lookup address information: Name or service not known";
        assert_eq!(
            of(&[("a,b", &format!("resolve a,b: {unknown}"))]),
            "1 error occurred:\n\t* failed to resolve a,b: lookup a,b: no such host\n\n"
        );
        // unsu texts
        assert_eq!(
            of(&[("x/h:1", "resolve h: timed out"), ("x/h:1", "other")]),
            "2 errors occurred:\n\t* failed to resolve x/h:1: lookup h: timed out\n\t* failed to join \
             x/h:1: other\n\n"
        );
        assert_eq!(join_error(&JoinError::Stopped), "the member stopped");
    }

    // req: API-009, ARC-6
    #[tokio::test]
    async fn what_waits_has_no_copy_of_the_pool() {
        const FILTER: &str = "Name == a";
        let pool = Arc::new(Noted::default());
        let view: Arc<dyn View> = pool.clone();
        let gossip = Gossip {
            lan: Some(Arc::downgrade(&view)),
            wan: Some(Arc::downgrade(&view)),
            events: None,
        };
        let noted = || std::mem::take(&mut *pool.0.lock().unwrap());
        let ask = |filter: Option<&'static str>| {
            let gossip = gossip.clone();
            tokio::spawn(async move {
                match filter {
                    Some(filter) => gossip.members(false, filter).await.unwrap().1,
                    None => gossip.own().await.1,
                }
            })
        };

        // Each copy under a permit, that of a filter also in a place, and the permit comes along.
        for (filter, want) in [
            (Some(""), vec![(3, 2)]),
            (Some(FILTER), vec![(3, 1)]),
            (None, vec![(3, 2); 2]),
        ] {
            let permit = ask(filter).await.unwrap();
            assert_eq!(noted(), want, "{filter:?}");
            assert_eq!(free(), (3, 2), "{filter:?}");
            drop(permit);
        }

        // All permits are taken, then all places of the filters.
        for (permits, filters) in [
            (true, &[Some(""), Some(FILTER), None][..]),
            (false, &[Some(FILTER)]),
        ] {
            let held = if permits {
                all_permits().await
            } else {
                all_filters().await
            };
            // Each gives its permit to the next.
            let request = |filter: &Option<_>| {
                let answer = ask(*filter);
                tokio::spawn(async move { drop(answer.await.unwrap()) })
            };
            let waiting: Vec<_> = filters.iter().cycle().take(12).map(request).collect();
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert_eq!(noted(), []);
            drop(held);
            for request in waiting {
                request.await.unwrap();
            }
            assert!(noted().len() >= 12);
        }
    }
}
