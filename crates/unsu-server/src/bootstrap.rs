//! `bootstrap_expect` (`server.md` §3; rulings M4d-Q24, Q34, Q45, Q46): a server waits for the
//! expected number of unsu servers, asks each of them for its Raft peers, and initialises Raft
//! with every one of them as a voter. Start exactly `bootstrap_expect` servers: more, starting
//! together, can initialise different voter maps (crate docs, accepted risks).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use kiyome_codec::Options;
use kiyome_core::Clock;
use kiyome_gossip::MemberStatus;
use tokio::sync::broadcast::{self, error::RecvError};
use tokio::task::JoinSet;
use tracing::{error, info, warn};
use unsu_structs::DCSpecificRequest;

use crate::gossip::{GossipEvent, MemberView};
use crate::group::GroupTag;
use crate::leader::Members;
use crate::reconcile::{ServerMember, server_member};
use crate::server::Server;

/// The pauses between the `Status.Peers` attempts to one server: four attempts in all (unsu
/// values: `server.md` §11 leaves them open).
// ruling: M4d-Q24
const PEERS_PAUSES: [Duration; 3] = [
    Duration::from_secs(1),
    Duration::from_secs(2),
    Duration::from_secs(4),
];

/// The decode budget of a `Status.Peers` reply, in `kiyome_codec` units (unsu value): a
/// member that claims to be a server answers it, and bootstrap only asks whether it is empty.
// ruling: M4d-Q47
const PEERS_MAX_ELEMENTS: u64 = 256;

/// What [`expect`] runs with.
pub(crate) struct ExpectCtx {
    pub(crate) server: Server,
    pub(crate) lan: Arc<dyn Members>,
    /// The LAN events, subscribed once the pools run: a join before that is not lost, as the
    /// first attempt reads the members afresh.
    pub(crate) events: broadcast::Receiver<GossipEvent>,
    /// `bootstrap_expect`, 2 or more.
    pub(crate) expect: u32,
    /// `retry_interval`: how soon a failed `Status.Peers` sweep is tried again (ruling M4d-Q46).
    pub(crate) interval: Duration,
    pub(crate) clock: Arc<dyn Clock>,
}

/// How one attempt ended.
#[derive(Debug, PartialEq, Eq)]
enum Next {
    /// Bootstrap mode is over.
    Done,
    /// Try again on the next LAN join of a valid unsu server.
    Join,
    /// Try again on that join or after `retry_interval`, whichever comes first: a server did not
    /// answer `Status.Peers` (ruling M4d-Q46), or is in a group (ruling M4d-Q97).
    Timer,
}

/// The valid unsu servers counted toward `expect`: node ID to (member name, Raft address).
type Servers = BTreeMap<u128, (String, String)>;

/// What was logged of which member: its name and the message. An attempt repeats every
/// `retry_interval` while a server announces its group.
type Told = BTreeSet<(String, &'static str)>;

/// Runs `server.md` §3 steps 1 to 5 now and on each LAN join of a valid unsu server, and after a
/// failed `Status.Peers` sweep, or while a server announces its group, also every
/// `retry_interval` (rulings M4d-Q46, Q97), until one attempt bootstraps or a server reports a
/// cluster. A lost event counts as a join.
pub(crate) async fn expect(mut ctx: ExpectCtx) {
    let dc = ctx.server.0.config.datacenter.clone();
    let mut told = Told::new();
    loop {
        let timer = match attempt(&ctx, &dc, &mut told).await {
            Next::Done => return,
            Next::Join => None,
            Next::Timer => Some(ctx.clock.sleep(ctx.interval)),
        };
        let ticked = async {
            match timer {
                Some(t) => t.await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            () = ticked => {}
            joined = next_join(&mut ctx.events, &dc) => if !joined { return },
        }
    }
}

/// Waits for the next LAN join of a valid unsu server, or a lost event; false once the events
/// end.
async fn next_join(events: &mut broadcast::Receiver<GossipEvent>, dc: &str) -> bool {
    loop {
        match events.recv().await {
            Ok(GossipEvent::Join(m))
                if matches!(server_member(&m, dc), Some(ServerMember::Unsu { .. })) =>
            {
                return true;
            }
            Ok(_) => {}
            Err(RecvError::Lagged(_)) => return true,
            Err(RecvError::Closed) => return false,
        }
    }
}

/// One pass of `server.md` §3.
async fn attempt(ctx: &ExpectCtx, dc: &str, told: &mut Told) -> Next {
    // Step 1.
    if ctx.server.raft_data().await {
        info!("Raft data found, disabling bootstrap mode"); // server.md §3
        return Next::Done;
    }
    let me = ctx.server.metrics().borrow().id;
    let members = ctx.lan.members();
    told.retain(|(name, _)| members.iter().any(|m| m.name == *name));
    // ruling: M4d-Q97: the servers that announce a group come first, before a check can end the
    // attempt: they can be gone at the next. The tag alone ends nothing for good, as it may be
    // stale or forged. The Raft peers they report do. They are asked together, each address once,
    // so silent ones cost one timeout.
    let grouped = grouped(&members, dc, me);
    let mut asked = BTreeSet::new();
    let mut answers = JoinSet::new();
    for (_, name, addr) in &grouped {
        if told.insert((name.clone(), GROUPED)) {
            info!(server = name, "{GROUPED}");
        }
        if asked.insert(addr) {
            let (server, clock) = (ctx.server.clone(), Arc::clone(&ctx.clock));
            let (name, addr) = (name.clone(), addr.clone());
            answers.spawn(async move { (name, peers(&server, &*clock, &addr).await) });
        }
    }
    while let Some(answer) = answers.join_next().await {
        // Logged here, not in the tasks: the first with peers ends the attempt, with one line.
        if answer.is_ok_and(|(name, peers)| reports_peers(&name, peers) == Some(true)) {
            return Next::Done;
        }
    }
    let wait = if grouped.is_empty() {
        Next::Join
    } else {
        Next::Timer
    };
    let own = &ctx.server.0.rpc_addr;
    let Some(servers) = known(members, dc, ctx.expect, me, own, told) else {
        return wait;
    };
    // Step 3.
    if servers.len() < ctx.expect as usize {
        return wait;
    }
    // Step 4.
    for (id, (name, addr)) in &servers {
        if *id == me || grouped.iter().any(|(asked, ..)| asked == id) {
            continue;
        }
        match reports_peers(name, peers(&ctx.server, &*ctx.clock, addr).await) {
            Some(true) => return Next::Done,
            Some(false) => {}
            None => return Next::Timer,
        }
    }
    // One may have joined meanwhile, and one that was asked may be among `servers`.
    if !grouped.is_empty() || !self::grouped(&ctx.lan.members(), dc, me).is_empty() {
        return Next::Timer;
    }
    // Step 5: every node builds the same map from gossip, itself included (F3; ruling M4d-Q34).
    let voters: BTreeMap<u128, String> = servers.into_iter().map(|(id, (_, a))| (id, a)).collect();
    let peers = voters.values().cloned().collect::<Vec<_>>().join(",");
    info!(
        peers,
        "Found expected number of peers, attempting bootstrap"
    ); // server.md §3
    if let Err(e) = ctx.server.initialize(voters).await {
        // unsu text
        error!(error = %e, "bootstrap failed");
    }
    Next::Done
}

// unsu text
const GROUPED: &str = "server is in a Raft group: not bootstrapping while it is there";

/// The alive unsu servers other than `me` that announce a Raft group, its ID known or not (ruling
/// M4d-Q97): node ID, member name and Raft address.
fn grouped(members: &[MemberView], dc: &str, me: u128) -> Vec<(u128, String, String)> {
    let alive = members.iter().filter(|m| m.status == MemberStatus::Alive);
    alive
        .filter_map(|m| match server_member(m, dc) {
            Some(ServerMember::Unsu {
                id, addr, group, ..
            }) if id != me && group != GroupTag::Absent => Some((id, m.name.clone(), addr)),
            _ => None,
        })
        .collect()
}

/// Step 4 for the answer of one server: whether it reports Raft peers, which is logged, as is no
/// answer (`None`).
fn reports_peers(name: &str, peers: Option<Vec<String>>) -> Option<bool> {
    match &peers {
        Some(p) if !p.is_empty() => info!(
            server = name,
            "Existing Raft peers reported by server, disabling bootstrap mode" // server.md §3
        ),
        Some(_) => {}
        None => warn!(
            server = name,
            "no Status.Peers answer from a server: bootstrap tries again later" // unsu text
        ),
    }
    peers.map(|p| !p.is_empty())
}

// server.md §3
const CONFLICT: &str =
    "Member has a conflicting expect value. All nodes should expect the same number.";
const BOOTSTRAP_MEMBER: &str = "Member has bootstrap mode. Expect disabled.";

/// Step 2 over `members`, then ruling M4d-Q45: the alive valid unsu servers, or `None` when
/// this attempt ends. Go servers and malformed members are no servers here (rulings M4d-Q10,
/// Q19). A conflicting `expect` or a `bootstrap` tag ends only this attempt, as §3 step 2
/// "returns" (ruling M4d-Q46). So does an aliased address: two node IDs at one address, or
/// another node ID at this server's own RPC address `own`, so the voter map's addresses are
/// unique, as the reconciler's learner guard keeps them (M4d-Q43). Each reason is logged once per
/// member (`told`).
fn known(
    members: Vec<MemberView>,
    dc: &str,
    expect: u32,
    me: u128,
    own: &str,
    told: &mut Told,
) -> Option<Servers> {
    let mut servers = Servers::new();
    let mut at: BTreeMap<String, u128> = BTreeMap::new();
    for m in members {
        if m.status != MemberStatus::Alive {
            continue;
        }
        let Some(ServerMember::Unsu {
            id,
            addr,
            bootstrap,
            expect: theirs,
            ..
        }) = server_member(&m, dc)
        else {
            continue;
        };
        if theirs.is_some_and(|e| e != 0 && e != expect) {
            if told.insert((m.name.clone(), CONFLICT)) {
                error!(member = m.name, "{CONFLICT}");
            }
            return None;
        }
        if bootstrap {
            if told.insert((m.name.clone(), BOOTSTRAP_MEMBER)) {
                warn!(member = m.name, "{BOOTSTRAP_MEMBER}");
            }
            return None;
        }
        let aliased = if id != me && addr == own {
            Some("another server claims this server's RPC address")
        } else if at.insert(addr.clone(), id).is_some_and(|other| other != id) {
            Some("two servers claim one address")
        } else if servers.contains_key(&id) {
            Some("two members claim one node ID")
        } else {
            None
        };
        if let Some(why) = aliased {
            // unsu text; ruling: M4d-Q45
            if told.insert((m.name.clone(), why)) {
                warn!(member = m.name, address = addr, why, "bootstrap refused");
            }
            return None;
        }
        servers.insert(id, (m.name, addr));
    }
    Some(servers)
}

/// The Raft peers the server at `addr` reports, asked up to four times with the pauses of
/// [`PEERS_PAUSES`], each call within `performance.rpc_hold_timeout` (ruling M4d-Q24); `None`
/// when it never answered.
async fn peers(server: &Server, clock: &dyn Clock, addr: &str) -> Option<Vec<String>> {
    let req = DCSpecificRequest {
        datacenter: server.0.config.datacenter.clone(),
        ..DCSpecificRequest::default()
    };
    let body = kiyome_codec::to_vec_with(&req, Options::consul()).ok()?;
    let hold = server.0.config.performance.rpc_hold_timeout;
    let mut pauses = PEERS_PAUSES.iter();
    loop {
        let reply = server.0.forward.call_to(addr, "Status.Peers", &body, hold);
        if let Ok(r) = reply.await {
            return decode_peers(&r);
        }
        clock.sleep(*pauses.next()?).await;
    }
}

/// A `Status.Peers` reply within [`PEERS_MAX_ELEMENTS`]; `None` when it does not decode.
fn decode_peers(reply: &[u8]) -> Option<Vec<String>> {
    let mut opts = Options::consul();
    opts.max_elements = Some(PEERS_MAX_ELEMENTS);
    kiyome_codec::from_slice_with(reply, opts).ok()
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::sync::Mutex;

    use kiyome_gossip::{PoolError, Vsn};

    use super::*;
    use crate::support::{Cluster, Opts, PORT, SimClock, capture, sim};

    const ME: u128 = 1;
    const OWN: &str = "192.0.2.1:8300";

    /// An alive unsu server of `dc1` with node ID `id` at gossip IP `ip` and `port` tag 8300.
    fn server(name: &str, id: u128, ip: &str) -> MemberView {
        let tags = [
            ("role", "consul"),
            ("dc", "dc1"),
            ("port", "8300"),
            ("unsu", "0.1.0"),
            ("expect", "3"),
        ];
        let mut tags: BTreeMap<String, String> = tags
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        tags.insert("id".into(), uuid::Uuid::from_u128(id).to_string());
        MemberView {
            name: name.into(),
            addr: SocketAddr::new(ip.parse().unwrap(), 8301),
            tags,
            status: MemberStatus::Alive,
            vsn: Vsn([1, 5, 2, 2, 5, 4]),
        }
    }

    /// A msgpack array of `n` empty strings.
    fn empty_strings(n: u32) -> Vec<u8> {
        let mut v = vec![0xdd];
        v.extend(n.to_be_bytes());
        v.resize(v.len() + n as usize, 0xa0);
        v
    }

    // req: RFT-004
    #[test]
    fn peers_replies_decode_within_a_budget() {
        let peers = vec!["192.0.2.1:8300".to_owned(), "192.0.2.2:8300".to_owned()];
        let reply = kiyome_codec::to_vec_with(&peers, Options::consul()).unwrap();
        assert_eq!(decode_peers(&reply), Some(peers));
        // The array and its elements: 255 fit, 256 do not.
        assert_eq!(
            decode_peers(&empty_strings(255)).map(|p| p.len()),
            Some(255)
        );
        assert_eq!(decode_peers(&empty_strings(256)), None);
    }

    fn known_of(members: Vec<MemberView>) -> Option<Vec<u128>> {
        known(members, "dc1", 3, ME, OWN, &mut Told::new()).map(|s| s.into_keys().collect())
    }

    // req: RFT-004, SEC-004
    #[test]
    fn aliased_addresses_refuse_the_attempt() {
        let me = server("s1", ME, "192.0.2.1");
        let s2 = server("s2", 2, "192.0.2.2");
        let s3 = server("s3", 3, "192.0.2.3");
        assert_eq!(
            known_of(vec![me.clone(), s2.clone(), s3]),
            Some(vec![1, 2, 3])
        );
        // Another node ID at this server's own RPC address.
        assert_eq!(
            known_of(vec![s2.clone(), server("x", 9, "192.0.2.1")]),
            None
        );
        // Two node IDs at one address, neither of them this server's.
        let x = server("x", 9, "192.0.2.2");
        assert_eq!(known_of(vec![me.clone(), s2.clone(), x]), None);
        // One node ID on two members.
        assert_eq!(known_of(vec![me, s2, server("x", 2, "192.0.2.3")]), None);
    }

    // req: RFT-004
    #[test]
    fn a_server_in_a_group_ends_the_attempt() {
        // ruling: M4d-Q97 (amended): and is tried again on the timer.
        let mut sim = sim(200);
        let opts = Opts {
            no_bootstrap: true,
            ..Opts::default()
        };
        let c = Cluster::start(&mut sim, 1, &opts);
        sim.client("test", async move {
            c.started().await?;
            let s = c.server(1).unwrap();
            let me = s.metrics().borrow().id;
            for (tag, status, next) in [
                (Some("a1".repeat(16)), MemberStatus::Alive, Next::Timer),
                (Some("0".repeat(32)), MemberStatus::Alive, Next::Timer),
                (Some("0".repeat(32)), MemberStatus::Failed, Next::Join),
                (None, MemberStatus::Alive, Next::Join),
            ] {
                let mut x = server("x", 9, "192.0.2.9");
                x.status = status;
                x.tags
                    .extend(tag.map(|t| (crate::gossip::GROUP_TAG.to_owned(), t)));
                // One server short of `expect`.
                let ctx = ctx(&s, 3, vec![vec![server("s1", me, "192.0.2.1"), x]]);
                assert_eq!(attempt(&ctx, "dc1", &mut Told::new()).await, next);
            }
            // It joins after the attempt has read the members.
            let mut alone = vec![server("s1", me, "192.0.2.1")];
            alone[0].tags.remove("expect");
            let mut x = server("x", 9, "192.0.2.9");
            x.tags
                .insert(crate::gossip::GROUP_TAG.into(), "a1".repeat(16));
            let joined = [alone.clone(), vec![x]].concat();
            let ctx = ctx(&s, 1, vec![alone, joined]);
            assert_eq!(attempt(&ctx, "dc1", &mut Told::new()).await, Next::Timer);
            assert!(!s.raft_data().await);
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: RFT-004
    #[test]
    fn silent_servers_of_a_group_hold_the_attempt_for_one_timeout() {
        let logs = capture::Logs::default();
        let mut sim = sim(200);
        for name in ["x1", "x2", "x3"] {
            sim.host(name, || async {
                let l = turmoil::net::TcpListener::bind(("0.0.0.0", PORT)).await?;
                let mut open = Vec::new();
                loop {
                    open.push(l.accept().await?);
                }
            });
        }
        let opts = Opts {
            no_bootstrap: true,
            ..Opts::default()
        };
        let c = Cluster::start(&mut sim, 1, &opts);
        sim.client("test", async move {
            c.started().await?;
            let s = c.server(1).unwrap();
            // Two members share the address of x3.
            let tagged = |id, host: &str| {
                let ip = turmoil::lookup(host).to_string();
                let mut x = server(&format!("m{id}"), id, &ip);
                x.tags
                    .insert(crate::gossip::GROUP_TAG.into(), "a1".repeat(16));
                x
            };
            let members = [(11, "x1"), (12, "x2"), (13, "x3"), (14, "x3")];
            let members = members.map(|(id, host)| tagged(id, host)).to_vec();
            let mut took = Vec::new();
            // The third attempt knows three servers, as many as it expects, and asks none again.
            for members in [
                members[..1].to_vec(),
                members.clone(),
                members[..3].to_vec(),
            ] {
                let start = turmoil::elapsed();
                let ctx = ctx(&s, 3, vec![members]);
                assert_eq!(attempt(&ctx, "dc1", &mut Told::new()).await, Next::Timer);
                took.push(turmoil::elapsed().saturating_sub(start));
            }
            assert!(took[0] > Duration::from_secs(7), "{took:?}");
            assert!(took[1] < took[0] + Duration::from_secs(1), "{took:?}");
            assert!(took[2] < took[0] + Duration::from_secs(1), "{took:?}");
            Ok(())
        });
        tracing::subscriber::with_default(logs.clone(), || sim.run()).unwrap();
        let unanswered = |l: &&String| l.contains("no Status.Peers answer");
        // One address of the first attempt and three of each other.
        assert_eq!(logs.lines().iter().filter(unanswered).count(), 7);
    }

    /// Answers any call at 10 s into the simulation with one Raft peer.
    #[derive(Clone)]
    struct OnePeer;

    impl kiyome_rpc::Router for OnePeer {
        async fn call(&self, _: String, _: Vec<u8>, _: SocketAddr) -> kiyome_rpc::Reply {
            crate::support::until(Duration::from_secs(10)).await;
            Ok(kiyome_codec::to_vec_with(&["192.0.2.1:8300"], Options::consul()).unwrap())
        }
    }

    // req: RFT-004
    #[test]
    fn answers_that_come_together_are_logged_once() {
        let logs = capture::Logs::default();
        let mut sim = sim(60);
        let hosts = ["x1", "x2", "x3", "x4", "x5", "x6", "x7", "x8"];
        for name in hosts {
            sim.host(name, || async {
                let l = turmoil::net::TcpListener::bind(("0.0.0.0", PORT)).await?;
                let (mut io, peer) = l.accept().await?;
                // The connection type byte (`rpc.md` §1).
                tokio::io::AsyncReadExt::read_u8(&mut io).await?;
                let session = kiyome_rpc::SessionConfig::default();
                let served = kiyome_rpc::serve_session(Box::new(io), peer, OnePeer, session);
                Ok(served.await?)
            });
        }
        let opts = Opts {
            no_bootstrap: true,
            ..Opts::default()
        };
        let c = Cluster::start(&mut sim, 1, &opts);
        sim.client("test", async move {
            c.started().await?;
            let s = c.server(1).unwrap();
            let members = (11..).zip(hosts).map(|(id, host)| {
                let mut x = server(host, id, &turmoil::lookup(host).to_string());
                x.tags
                    .insert(crate::gossip::GROUP_TAG.into(), "a1".repeat(16));
                x
            });
            let ctx = ctx(&s, 3, vec![members.collect()]);
            assert_eq!(attempt(&ctx, "dc1", &mut Told::new()).await, Next::Done);
            Ok(())
        });
        tracing::subscriber::with_default(logs.clone(), || sim.run()).unwrap();
        let existing = |l: &&String| l.contains("Existing Raft peers reported by server");
        assert_eq!(logs.lines().iter().filter(existing).count(), 1);
    }

    fn ctx(s: &Server, expect: u32, members: Vec<Vec<MemberView>>) -> ExpectCtx {
        ExpectCtx {
            server: s.clone(),
            lan: Arc::new(Fake(members.into())),
            events: broadcast::channel(1).1,
            expect,
            interval: Duration::from_secs(30),
            clock: Arc::new(SimClock::new(0)),
        }
    }

    /// A pool that shows the next of its member lists at each call, and the last one for good.
    struct Fake(Mutex<Vec<Vec<MemberView>>>);

    impl Members for Fake {
        fn members(&self) -> Vec<MemberView> {
            let mut lists = self.0.lock().unwrap();
            if lists.len() > 1 {
                lists.remove(0)
            } else {
                lists[0].clone()
            }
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
}
