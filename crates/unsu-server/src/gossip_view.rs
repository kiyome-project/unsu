//! The gossip pools as the agent's routes show them (http-api.md §7.6, §9.13, §9.26).

use std::collections::BTreeMap;
use std::sync::{Arc, Weak};

use kiyome_gossip::{Coordinate, MemberStatus, Pool, SerfMember, Transport, Vsn};
use serde::Serialize;
use serde::de::DeserializeOwned;
use unsu_structs::AgentMember;

use crate::endpoints::{compile, evaluation_ends, keep};
use crate::offload::{Kind, Permit, offload_on};

/// A pool, whatever its transport.
trait View: Send + Sync {
    fn members(&self) -> Vec<SerfMember>;
    fn own(&self) -> AgentMember;
    fn coordinate(&self) -> Coordinate;
    fn is_encrypted(&self) -> bool;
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
}

/// A group of `Stats` in `/v1/agent/self`.
type Stats = BTreeMap<&'static str, String>;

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
}

impl Gossip {
    /// The view of the pools `lan` and `wan`.
    #[must_use]
    pub fn new<T: Transport>(lan: &Arc<Pool<T>>, wan: Option<&Arc<Pool<T>>>) -> Self {
        let weak = |pool: &Arc<Pool<T>>| -> Weak<dyn View> {
            let pool: Weak<Pool<T>> = Arc::downgrade(pool);
            pool
        };
        Self {
            lan: Some(weak(lan)),
            wan: wan.map(weak),
        }
    }

    /// Not to be held over an `await`: a pool that is shared at its shutdown is not waited for.
    fn pool(&self, wan: bool) -> Option<Arc<dyn View>> {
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
