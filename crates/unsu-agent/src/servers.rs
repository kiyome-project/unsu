//! Which servers a client agent asks (ruling M9-Q3).

use std::collections::BTreeMap;
use std::fmt;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use kiyome_core::rng::{below, shuffle};
use kiyome_core::{Env, Rng};
use kiyome_gossip::{Pool, Transport};
use tokio::sync::broadcast::{self, error::RecvError};
use tokio::sync::watch;
use tokio::time::{Instant, timeout_at};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};
use unsu_rpc::{GROUP_LEN, group_id};
use unsu_server::{GROUP_TAG, GossipEvent, SERVER_ROLE, UNSU_TAG, agent_member};
use unsu_structs::AgentMember;

/// `gossip.md` §13.1: the status of a member that is there.
const ALIVE: i64 = 1;

/// `gossip.md` §13.1: that of one that is gone for good, as it left.
const LEFT: i64 = 3;

/// How often an agent says that there are servers of several clusters (ruling M9-Q3).
const WARN_EVERY: Duration = Duration::from_secs(60);

/// When the server is chosen anew without a reason: after this and up to a minute more
/// (`agent.md` §8.2, ruling M9-Q3).
const REDRAW: Duration = Duration::from_secs(120);

/// Servers that share one state: the unsu servers of one Raft group, or all Consul servers. Its text
/// is what an agent keeps over a restart.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Group(String);

impl Group {
    /// The text of the Consul servers, which do not say to which group they belong.
    const CONSUL: &str = "consul";

    /// The group with the text `text`: [`Group::as_str`]'s; none for any other.
    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        let is_group =
            text == Self::CONSUL || group_id(text).is_some_and(|id| id != [0; GROUP_LEN]);
        is_group.then(|| Self(text.to_owned()))
    }

    /// Its text: the ID of the Raft group, or `consul`.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Group {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// What [`choose`] finds.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Choice {
    /// The RPC addresses of the servers to ask, sorted.
    pub servers: Vec<String>,
    /// The live unsu servers beside them that do not know their group yet: as a cluster forms, its
    /// servers learn it one after the other. They are not asked, but what is under way there goes on.
    pub nameless: Vec<String>,
    /// Their group; `None` if there is no server, or only ones that do not know theirs yet.
    pub group: Option<Group>,
    /// How many groups have a live server.
    pub groups: usize,
}

/// The servers among the `members` of the LAN pool that an agent of the datacenter `dc` asks, which
/// it asked those of `last` before (ruling M9-Q3): the live ones of one group. That is `last` as long
/// as a server of it is listed which has not left, a failed one too, so perhaps none is live; else
/// the largest. unsu servers that do not know their group count only without any other.
#[must_use]
pub fn choose(members: &[AgentMember], dc: &str, last: Option<&Group>) -> Choice {
    let mut groups: BTreeMap<Option<Group>, Vec<String>> = BTreeMap::new();
    for m in members {
        if let Some((group, addr)) = server(m, dc) {
            let live = groups.entry(group).or_default();
            live.extend((m.status == ALIVE).then_some(addr));
        }
    }
    let nameless = groups.remove(&None).unwrap_or_default();
    let last = last
        .cloned()
        .filter(|l| groups.contains_key(&Some(l.clone())));
    groups.retain(|_, live| !live.is_empty());
    let count = groups.len();
    let largest = groups.iter().max_by_key(|(_, servers)| servers.len());
    let group = last.or_else(|| largest.and_then(|(group, _)| group.clone()));
    let (mut servers, mut nameless) = match &group {
        Some(_) => (groups.remove(&group).unwrap_or_default(), nameless),
        None => (nameless, Vec::new()),
    };
    servers.sort();
    nameless.sort();
    Choice {
        servers,
        nameless,
        group,
        groups: count,
    }
}

/// The group and the RPC address of `m` if it is a server of `dc` that has not left (`gossip.md`
/// §4). The inner `None` is that of an unsu server without a group.
fn server(m: &AgentMember, dc: &str) -> Option<(Option<Group>, String)> {
    let tag = |name: &str| m.tags.as_ref()?.get(name).map(String::as_str);
    if m.status == LEFT || tag("role") != Some(SERVER_ROLE) || tag("dc") != Some(dc) {
        return None;
    }
    let ip: IpAddr = m.addr.parse().ok()?;
    let port: u16 = tag("port")?.parse().ok().filter(|port| *port > 0)?;
    let group = if tag(UNSU_TAG).is_none() {
        Some(Group(Group::CONSUL.to_owned()))
    } else {
        tag(GROUP_TAG)
            .filter(|id| *id != Group::CONSUL)
            .and_then(Group::parse)
    };
    Some((group, SocketAddr::new(ip, port).to_string()))
}

/// The servers in the order in which they are asked, and the one that is asked now.
#[derive(Debug, Default)]
struct Order {
    /// Of all of them; `None` if they do not know it.
    group: Option<Group>,
    servers: Vec<String>,
    /// [`Choice::nameless`]
    nameless: Vec<String>,
    at: usize,
}

impl Order {
    /// Those that are not gone: the servers, and what may prove to be one of them.
    fn there(&self) -> impl Iterator<Item = &String> {
        self.servers.iter().chain(&self.nameless)
    }
}

/// The servers that a client asks: all requests go to one, until it fails.
#[derive(Debug, Default)]
pub(crate) struct Servers(watch::Sender<Order>);

/// Whether the servers to ask are others than at the last look.
pub(crate) struct News(watch::Receiver<Order>);

impl News {
    /// Takes the present ones as seen.
    pub(crate) fn seen(&mut self) {
        self.0.borrow_and_update();
    }

    /// Ends once there are others and there is one.
    pub(crate) async fn next(&mut self) {
        while self.0.changed().await.is_ok() {
            if !self.0.borrow_and_update().servers.is_empty() {
                return;
            }
        }
        // The agent stops.
        std::future::pending::<()>().await;
    }
}

impl Servers {
    /// `servers` in this order.
    pub(crate) fn fixed(servers: Vec<String>) -> Self {
        Self(watch::Sender::new(Order {
            group: None,
            servers,
            nameless: Vec::new(),
            at: 0,
        }))
    }

    /// The server to ask.
    pub(crate) fn current(&self) -> Option<String> {
        self.asked().map(|(addr, _)| addr)
    }

    /// The server to ask and its group.
    pub(crate) fn asked(&self) -> Option<(String, Option<Group>)> {
        let order = self.0.borrow();
        let addr = order.servers.get(order.at)?;
        Some((addr.clone(), order.group.clone()))
    }

    pub(crate) fn len(&self) -> usize {
        self.0.borrow().servers.len()
    }

    /// Ends once there is a server to ask.
    pub(crate) async fn found(&self) {
        let mut order = self.0.subscribe();
        // The sender lives as long as `self`.
        let _ = order.wait_for(|order| !order.servers.is_empty()).await;
    }

    /// A look at whether they change from now on.
    pub(crate) fn news(&self) -> News {
        News(self.0.subscribe())
    }

    /// Goes on to the next server if `addr` is the one asked now: whoever failed there before
    /// changes nothing.
    pub(crate) fn failed(&self, addr: &str) {
        self.0.send_if_modified(|order| {
            if order.servers.get(order.at).is_some_and(|now| now == addr) {
                order.at = (order.at + 1) % order.servers.len();
            }
            false
        });
    }

    /// All of them, in the order in which they are asked.
    pub(crate) fn all(&self) -> Vec<String> {
        self.0.borrow().servers.clone()
    }

    /// Goes on to `other` if `addr` is the one asked now.
    pub(crate) fn prefer(&self, addr: &str, other: &str) {
        self.0.send_if_modified(|order| {
            let other = order.servers.iter().position(|s| s == other);
            if let Some(other) = other
                && order.servers.get(order.at).is_some_and(|now| now == addr)
            {
                order.at = other;
            }
            false
        });
    }

    pub(crate) fn knows(&self, addr: &str) -> bool {
        self.0.borrow().servers.iter().any(|s| s == addr)
    }

    /// The one after `addr` in the order; the one that is asked now if `addr` is none of them.
    pub(crate) fn after(&self, addr: &str) -> Option<String> {
        let order = self.0.borrow();
        let at = order.servers.iter().position(|s| s == addr);
        let next = at.map_or(order.at, |at| (at + 1) % order.servers.len());
        order.servers.get(next).cloned()
    }

    /// Ends once `addr` has failed or left, or is a server of another group.
    pub(crate) async fn gone(&self, addr: &str) {
        let mut order = self.0.subscribe();
        // The sender lives as long as `self`.
        let _ = order
            .wait_for(|order| !order.there().any(|s| s == addr))
            .await;
    }

    /// Whether `addr`, which has taken a write, is a server to ask. One that does not know its group yet
    /// may prove to be of another cluster, so this waits until it is known, `until` at the latest. It
    /// is at once for a server of Consul, which has no group to learn.
    pub(crate) async fn is_ours(&self, addr: &str, until: Instant) -> bool {
        let mut order = self.0.subscribe();
        let settled = order.wait_for(|order| !order.nameless.iter().any(|s| s == addr));
        let settled = timeout_at(until, settled).await;
        settled.is_ok_and(|order| order.is_ok_and(|order| order.servers.iter().any(|s| s == addr)))
    }

    /// Gives each server to `gone` that is gone as in [`Servers::gone`]. Never ends.
    pub(crate) async fn each_gone(&self, gone: impl Fn(&str)) {
        let mut order = self.0.subscribe();
        let there = |order: &Order| order.there().cloned().collect::<Vec<_>>();
        let mut before = there(&order.borrow_and_update());
        // The sender lives as long as `self`.
        while order.changed().await.is_ok() {
            let now = there(&order.borrow_and_update());
            before
                .iter()
                .filter(|s| !now.contains(s))
                .for_each(|s| gone(s));
            before = now;
        }
    }

    /// Goes on to a random server, the same one perhaps. Calls under way stay where they are.
    fn redraw(&self, rng: &dyn Rng) {
        self.0.send_if_modified(|order| {
            shuffle(rng, &mut order.servers);
            order.at = 0;
            debug!(server = order.servers.first(), "drawn anew"); // unsu text
            false
        });
    }

    /// Redraws every 2 to 3 minutes. Never ends.
    pub(crate) async fn redraw_often(&self, env: &Env) {
        loop {
            let more = below(&**env.rng(), 60_000).unwrap_or_default();
            let wait = REDRAW + Duration::from_millis(more);
            env.clock().sleep(wait).await;
            self.redraw(&**env.rng());
        }
    }

    /// Only `servers`, sorted, are there from now on.
    #[cfg(test)]
    pub(crate) fn set(&self, servers: Vec<String>, group: Option<Group>, rng: &dyn Rng) {
        let found = Choice {
            servers,
            group,
            ..Choice::default()
        };
        self.adopt(found, rng);
    }

    /// Takes over the sorted servers of `found`, in a new random order if they are others than before.
    pub(crate) fn adopt(&self, found: Choice, rng: &dyn Rng) {
        let Choice {
            mut servers,
            nameless,
            group,
            ..
        } = found;
        self.0.send_if_modified(|order| {
            order.group = group;
            let others = order.nameless != nameless;
            order.nameless = nameless;
            let mut before = order.servers.clone();
            before.sort();
            if before == servers {
                return others;
            }
            info!(?servers, "servers"); // unsu text
            shuffle(rng, &mut servers);
            order.servers = std::mem::take(&mut servers);
            order.at = 0;
            true
        });
    }
}

/// Keeps `servers` and `group` in step with the pool `lan`, whose events are `events`, until `stop`.
pub(crate) async fn follow<T: Transport>(
    lan: Arc<Pool<T>>,
    mut events: broadcast::Receiver<GossipEvent>,
    dc: String,
    servers: Arc<Servers>,
    group: Arc<watch::Sender<Option<Group>>>,
    env: Env,
    stop: CancellationToken,
) {
    // Which of the two warnings came last, and when.
    let mut warned: Option<(bool, Duration)> = None;
    loop {
        let members: Vec<_> = lan.members().into_iter().map(agent_member).collect();
        let last = group.borrow().clone();
        let found = choose(&members, &dc, last.as_ref());
        drop(members);
        let now = env.clock().monotonic();
        // The group stays, but no server of it is there.
        let cut_off = found.servers.is_empty();
        let new = |(what, at)| what != cut_off || now.saturating_sub(at) >= WARN_EVERY;
        if found.groups < if cut_off { 1 } else { 2 } {
            warned = None;
        } else if warned.is_none_or(new) {
            warned = Some((cut_off, now));
            let group = found.group.as_ref().map(Group::as_str);
            // unsu text
            if cut_off {
                warn!(
                    group,
                    "only servers of another cluster are alive. This agent asks none of them while \
                     the LAN pool lists a failed server of its own cluster. If those do not come \
                     back, remove them with force-leave, wait until the pool forgets them \
                     (reconnect_timeout, 72 h), or start the agent without the group it has kept"
                );
            } else {
                warn!(
                    group,
                    groups = found.groups,
                    "the LAN pool has servers of several clusters: this agent stays with one \
                     group. Keep the clusters in pools of their own"
                );
            }
        }
        if found.group.is_some() && found.group != last {
            group.send_replace(found.group.clone());
        }
        servers.adopt(found, &**env.rng());
        tokio::select! {
            () = stop.cancelled() => return,
            () = env.clock().sleep(WARN_EVERY) => {}
            more = server_event(&mut events) => if !more { return },
        }
    }
}

/// Waits for an event of a server, or one that was lost; `false` at the end of the pool.
async fn server_event(events: &mut broadcast::Receiver<GossipEvent>) -> bool {
    loop {
        let m = match events.recv().await {
            Ok(
                GossipEvent::Join(m)
                | GossipEvent::Leave(m)
                | GossipEvent::Failed(m)
                | GossipEvent::Update(m)
                | GossipEvent::Reap(m),
            ) => m,
            Ok(GossipEvent::User { .. }) => continue,
            Err(RecvError::Lagged(_)) => return true,
            Err(RecvError::Closed) => return false,
        };
        if m.tags.get("role").is_some_and(|role| role == SERVER_ROLE) {
            return true;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use kiyome_core::SystemClock;
    use kiyome_gossip::{MemberStatus, Vsn};
    use kiyome_testkit::{SeededRng, SeqIdGen};
    use tokio::time::timeout;
    use unsu_server::MemberView;

    use super::*;

    const A: &str = "0000000000000000000000000000000a";
    const B: &str = "0000000000000000000000000000000b";
    const ZEROS: &str = "00000000000000000000000000000000";
    const FAILED: i64 = 4;

    /// A live member `10.0.0.<i>` of `dc1` with `tags`.
    fn member(i: u8, tags: &[(&str, &str)]) -> AgentMember {
        let mut all = vec![("dc", "dc1")];
        all.extend(tags);
        AgentMember {
            name: format!("n{i}"),
            addr: format!("10.0.0.{i}"),
            port: 8301,
            status: ALIVE,
            tags: Some(
                all.iter()
                    .map(|(k, v)| ((*k).into(), (*v).into()))
                    .collect(),
            ),
            ..AgentMember::default()
        }
    }

    fn consul(i: u8) -> AgentMember {
        member(i, &[("role", "consul"), ("port", "8300")])
    }

    fn unsu(i: u8, group: Option<&str>) -> AgentMember {
        let mut m = consul(i);
        let tags = m.tags.as_mut().unwrap();
        tags.insert("unsu".into(), "0.1.0".into());
        if let Some(group) = group {
            tags.insert("unsu_group".into(), group.into());
        }
        m
    }

    fn with(mut m: AgentMember, tag: &str, value: &str) -> AgentMember {
        m.tags.as_mut().unwrap().insert(tag.into(), value.into());
        m
    }

    fn addrs(hosts: &[u8]) -> Vec<String> {
        hosts.iter().map(|i| format!("10.0.0.{i}:8300")).collect()
    }

    fn group(text: &str) -> Option<Group> {
        Group::parse(text)
    }

    // req: AGT-001
    #[test]
    fn only_live_servers_of_the_datacenter_are_asked() {
        let mut members = vec![
            unsu(1, Some(A)),
            member(2, &[("role", "node")]),
            with(unsu(3, Some(A)), "dc", "dc2"),
            with(unsu(4, Some(A)), "port", "0"),
            with(unsu(5, Some(A)), "port", "65536"),
            with(unsu(6, Some(A)), "port", "rpc"),
            with(unsu(8, Some(A)), "port", "8400"),
        ];
        let mut no_port = unsu(7, Some(A));
        no_port.tags.as_mut().unwrap().shift_remove("port");
        members.push(no_port);
        let mut no_tags = unsu(9, Some(A));
        no_tags.tags = None;
        members.push(no_tags);
        let mut no_ip = unsu(9, Some(A));
        no_ip.addr = "s9".into();
        members.push(no_ip);
        // gossip.md §13.1: none, leaving, left, failed
        for status in [0, 2, LEFT, FAILED] {
            let mut m = unsu(10, Some(A));
            m.status = status;
            members.push(m);
        }
        // gossip.md §2: a server of another datacenter as the WAN pool names it.
        let mut wan = with(consul(11), "dc", "dc2");
        wan.name = "n11.dc2".into();
        members.push(wan);
        let mut v6 = unsu(12, Some(A));
        v6.addr = "fd00::1".into();
        members.push(v6);
        let found = choose(&members, "dc1", None);
        assert_eq!(
            found.servers,
            ["10.0.0.1:8300", "10.0.0.8:8400", "[fd00::1]:8300"]
        );
        assert_eq!((found.group, found.groups), (group(A), 1));
        assert_eq!(choose(&[], "dc1", None), Choice::default());
    }

    // req: AGT-001 (ruling M9-Q3)
    #[test]
    fn one_group_is_asked() {
        let (a, b) = (|i| unsu(i, Some(A)), |i| unsu(i, Some(B)));
        let is = |mut m: AgentMember, status| {
            m.status = status;
            m
        };
        let two = [b(1), a(2), b(3)];
        let cut = [is(a(1), FAILED), is(a(2), LEFT), b(3)];
        let left = [is(a(1), LEFT), b(3)];
        let consuls = [consul(1), consul(2), a(3)];
        for (what, members, last, want, name, groups) in [
            ("the largest", &two[..], None, &[1, 3][..], group(B), 2),
            ("the last one", &two, group(A), &[2], group(A), 2),
            (
                "the last one is gone",
                &two,
                group("consul"),
                &[1, 3],
                group(B),
                2,
            ),
            ("Consul's", &consuls, None, &[1, 2], group("consul"), 2),
            ("Consul's before", &consuls, group(A), &[3], group(A), 2),
            // A short cut of the network moves nobody to the other cluster.
            ("the last one has failed", &cut, group(A), &[], group(A), 1),
            ("failed, but not the last", &cut, None, &[3], group(B), 1),
            ("the last one has left", &left, group(A), &[3], group(B), 1),
            ("one", &consuls[..2], group(B), &[1, 2], group("consul"), 1),
            // Of the same size: the same one each time.
            ("as large", &two[..2], None, &[1], group(B), 2),
        ] {
            let found = choose(members, "dc1", last.as_ref());
            let want = Choice {
                servers: addrs(want),
                nameless: Vec::new(),
                group: name,
                groups,
            };
            assert_eq!(found, want, "{what}");
        }
    }

    // req: AGT-001 (ruling M9-Q3)
    #[test]
    fn a_server_without_a_group_counts_only_alone() {
        // `consul` is no group ID of an unsu server.
        for none in [None, Some(ZEROS), Some("x"), Some("consul")] {
            let members = [unsu(1, none), unsu(2, none), unsu(3, Some(A))];
            let found = choose(&members, "dc1", None);
            assert_eq!((found.servers, found.groups), (addrs(&[3]), 1), "{none:?}");
            assert_eq!(found.nameless, addrs(&[1, 2]), "{none:?}");
            let found = choose(&members[..2], "dc1", group(A).as_ref());
            assert_eq!(found.servers, addrs(&[1, 2]), "{none:?}");
            assert_eq!(found.nameless, addrs(&[]), "{none:?}");
            assert_eq!((found.group, found.groups), (None, 0), "{none:?}");
        }
    }

    // req: AGT-001
    #[test]
    fn a_group_reads_back() {
        for text in [A, "consul"] {
            let group = Group::parse(text).unwrap();
            assert_eq!((group.as_str(), group.to_string().as_str()), (text, text));
        }
        for text in ["", ZEROS, "Consul", "0a"] {
            assert_eq!(Group::parse(text), None, "{text}");
        }
    }

    // req: AGT-001 (ruling M9-Q3)
    #[test]
    fn the_order_stays_until_the_set_changes() {
        let rng = SeededRng::new(3);
        let servers = Servers::default();
        assert_eq!((servers.current(), servers.len()), (None, 0));
        servers.failed("a");
        let all = || ["a", "b", "c", "d"].map(str::to_owned).to_vec();
        servers.set(all(), None, &rng);
        // Each once, then the first again.
        let asked = |n: usize| {
            let next = |_| {
                let now = servers.current().unwrap();
                servers.failed(&now);
                now
            };
            (0..n).map(next).collect::<Vec<_>>()
        };
        let round = asked(4);
        let mut sorted = round.clone();
        sorted.sort();
        assert_eq!(sorted, all());
        assert_ne!(round, all(), "drawn at random");
        servers.set(all(), group(A), &rng);
        assert_eq!(asked(4), round);
        assert_eq!(servers.asked(), Some((round[0].clone(), group(A))));
        // Drawn anew, all of them come up, and nobody is told that a server has gone.
        let mut told = servers.0.subscribe();
        let drawn: BTreeSet<_> = (0..50)
            .map(|_| {
                servers.redraw(&rng);
                servers.current().unwrap()
            })
            .collect();
        assert_eq!(drawn.len(), 4);
        assert!(!told.has_changed().unwrap());
        told.mark_unchanged();
        let round = asked(4);
        // A failure at a server that is not asked any more changes nothing.
        servers.failed(&round[1]);
        assert_eq!(servers.current().as_ref(), Some(&round[0]));
        servers.set(all()[..2].to_vec(), None, &rng);
        assert_eq!(servers.len(), 2);
        assert!(["a", "b"].contains(&servers.current().unwrap().as_str()));
    }

    // req: AGT-001 (agent.md §8.2, ruling M9-Q3)
    #[tokio::test(start_paused = true)]
    async fn the_server_is_drawn_anew_every_few_minutes() {
        let rng = Arc::new(SeededRng::new(3));
        let servers = Servers::fixed((0..100).map(|i| i.to_string()).collect());
        let env = Env::new(
            Arc::new(SystemClock::new()),
            rng,
            Arc::new(SeqIdGen::default()),
        );
        let second = Duration::from_secs(1);
        let watch = async {
            let (mut now, mut held, mut spans) = (servers.current(), 0, Vec::new());
            while spans.len() < 20 {
                tokio::time::sleep(second).await;
                held += 1;
                let next = servers.current();
                if next != now {
                    now = next;
                    spans.push(std::mem::take(&mut held));
                }
            }
            spans
        };
        let spans = tokio::select! {
            spans = watch => spans,
            () = servers.redraw_often(&env) => Vec::new(),
        };
        assert!(spans.iter().all(|s| *s >= 119), "{spans:?}");
        // The same one can come twice in a row, though seldom out of 100.
        let of_one = spans.iter().filter(|s| **s <= 181).count();
        assert!(of_one > 15, "{spans:?}");
    }

    // req: AGT-001 (ruling M9-Q5)
    #[tokio::test(start_paused = true)]
    async fn a_server_is_gone_once_it_is_no_server() {
        let (servers, rng) = (Servers::default(), SeededRng::new(3));
        servers.set(["a", "b"].map(str::to_owned).to_vec(), None, &rng);
        let gone = |addr| timeout(WARN_EVERY, servers.gone(addr));
        assert!(gone("a").await.is_err());
        gone("c").await.unwrap();
        let (gone, ()) = tokio::join!(gone("a"), async {
            servers.set(vec!["b".to_owned()], None, &rng);
        });
        gone.unwrap();
    }

    /// A cluster that forms: two of its servers show their group before the third does. A write that was
    /// under way there was given up, with an error for the program that sent it.
    // req: AGT-001, AGT-003
    #[tokio::test(start_paused = true)]
    async fn a_server_that_learns_its_group_last_is_not_gone() {
        let (servers, rng) = (Servers::default(), SeededRng::new(3));
        let pool = |groups: [Option<&str>; 3]| {
            let members = [1, 2, 3].map(|i| unsu(i, groups[usize::from(i) - 1]));
            choose(&members, "dc1", None)
        };
        servers.adopt(pool([None; 3]), &rng);
        let two = addrs(&[2]).remove(0);
        let closed = std::cell::RefCell::new(Vec::new());
        let steps = async {
            for (groups, asked) in [
                ([Some(A), None, None], 1),
                ([Some(A), None, Some(A)], 2),
                ([Some(A); 3], 3),
                // That of another cluster is.
                ([Some(A), Some(B), Some(A)], 2),
            ] {
                assert!(timeout(WARN_EVERY, servers.gone(&two)).await.is_err());
                assert_eq!(*closed.borrow(), [""; 0]);
                servers.adopt(pool(groups), &rng);
                assert_eq!(servers.len(), asked);
            }
            servers.gone(&two).await;
            tokio::task::yield_now().await;
        };
        // `each_gone` looks at the first ones before there are others.
        tokio::select! {
            biased;
            () = servers.each_gone(|s| closed.borrow_mut().push(s.to_owned())) => {}
            () = steps => {}
        }
        assert_eq!(*closed.borrow(), [&*two]);
    }

    // req: AGT-001 (ruling M9-Q3)
    #[tokio::test(start_paused = true)]
    async fn only_events_of_servers_count() {
        let (tx, mut events) = broadcast::channel(2);
        let of = |role: &str| {
            GossipEvent::Join(MemberView {
                name: "n".to_owned(),
                addr: "10.0.0.1:8301".parse().unwrap(),
                tags: BTreeMap::from([("role".to_owned(), role.to_owned())]),
                status: MemberStatus::Alive,
                vsn: Vsn::default(),
            })
        };
        tx.send(of("node")).unwrap();
        assert!(
            timeout(WARN_EVERY, server_event(&mut events))
                .await
                .is_err()
        );
        tx.send(of(SERVER_ROLE)).unwrap();
        assert!(server_event(&mut events).await);
        // One that was lost may have been a server's.
        for _ in 0..3 {
            tx.send(of("node")).unwrap();
        }
        assert!(server_event(&mut events).await);
        drop(tx);
        assert!(!server_event(&mut events).await);
    }
}
