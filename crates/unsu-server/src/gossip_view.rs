//! The gossip pools as the agent's routes show them (http-api.md §7.6, §9.13, §9.26).

use std::collections::BTreeMap;
use std::sync::{Arc, Weak};

use kiyome_gossip::{Coordinate, MemberStatus, Pool, SerfMember, Transport, Vsn};
use unsu_structs::AgentMember;

use crate::endpoints::{compile, evaluation_ends, keep};
use crate::offload::{Kind, offload};

/// A pool, whatever its transport.
trait View: Send + Sync {
    fn members(&self) -> Vec<SerfMember>;
    fn coordinate(&self) -> Coordinate;
    fn is_encrypted(&self) -> bool;
}

impl<T: Transport> View for Pool<T> {
    fn members(&self) -> Vec<SerfMember> {
        Pool::members(self)
    }

    fn coordinate(&self) -> Coordinate {
        Pool::coordinate(self)
    }

    fn is_encrypted(&self) -> bool {
        !self.keyring().list().is_empty()
    }
}

/// The gossip pools as the agent's routes show them. Keeps neither alive: they must be the last to
/// stop (ruling M4d-Q31). The default has none.
#[derive(Clone, Default)]
pub struct Gossip {
    lan: Option<Weak<dyn View>>,
    wan: Option<Weak<dyn View>>,
}

impl Gossip {
    pub(crate) fn new<T: Transport>(lan: &Arc<Pool<T>>, wan: Option<&Arc<Pool<T>>>) -> Self {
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
    /// `None`: this server has no such pool, or no longer.
    ///
    /// # Errors
    /// The refusal of `filter` (http-api.md §7.6).
    pub async fn members(
        &self,
        wan: bool,
        filter: &str,
    ) -> Result<Option<Vec<AgentMember>>, String> {
        let filter = compile::<AgentMember>(filter).await.map_err(|e| e.text)?;
        let Some(members) = self.pool(wan).map(|pool| pool.members()) else {
            return Ok(None);
        };
        let kept = offload(Kind::filter(filter.is_some()), || {
            let until = evaluation_ends();
            let mut kept = Vec::new();
            for member in members {
                let member = agent_member(member);
                if keep(filter.as_ref(), until, &member)? {
                    kept.push(member);
                }
            }
            Ok(kept)
        });
        kept.await
            .map(Some)
            .map_err(|e: kiyome_rpc::ErrorReply| e.text)
    }

    /// This server's coordinate in the LAN pool.
    #[must_use]
    pub fn coordinate(&self) -> Option<Coordinate> {
        self.pool(false).map(|pool| pool.coordinate())
    }

    /// The group `serf_lan`, or with `wan` `serf_wan`, of http-api.md §7.6.
    #[must_use]
    pub fn stats(&self, wan: bool) -> Option<BTreeMap<&'static str, String>> {
        let pool = self.pool(wan)?;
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
        Some(stats)
    }
}

/// `m` as `/v1/agent/members` has it (http-api.md §7.6).
fn agent_member(m: SerfMember) -> AgentMember {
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
