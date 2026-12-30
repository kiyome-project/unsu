//! Whether a server has caught up since its start (ruling M8-Q9): it has applied all that the
//! leader had when this server first asked it, or it leads itself. Until then what is missing here
//! can be there, which Consul does not say (`dns.md` §15.1).

use std::future::{Future, pending};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use kiyome_core::Clock;
use kiyome_raft::openraft::{BasicNode, RaftMetrics};
use kiyome_rpc::EMPTY_MAP;
use tokio::sync::watch;
use unsu_rpc::Method;

use crate::Server;
use crate::health::{HEALTH_INTERVAL, Stats, parse_stats};

/// The pause after a leader gave no index (unsu value).
const RETRY: Duration = Duration::from_millis(250);

/// Follows `server` until it has caught up or stops; then [`Server::caught_up`] holds.
pub(crate) fn spawn(server: &Server) {
    let caught_up = Arc::clone(&server.0.caught_up);
    let (metrics, mut leadership) = (server.metrics(), server.leadership());
    let (forward, clock) = (Arc::clone(&server.0.forward), Arc::clone(&server.0.clock));
    let stop = server.0.stop.clone();
    let timer = Arc::clone(&clock);
    let ask = move |addr: String| {
        let (forward, clock) = (Arc::clone(&forward), Arc::clone(&timer));
        async move {
            let method = Method::StatusRaftStats.name();
            let reply = tokio::select! {
                r = forward.call_to(&addr, method, &EMPTY_MAP, HEALTH_INTERVAL) => r.ok(),
                () = clock.sleep(HEALTH_INTERVAL) => None,
            };
            parse_stats(&reply?).ok()
        }
    };
    tokio::spawn(async move {
        let leads = async {
            if leadership.wait_for(Option::is_some).await.is_err() {
                pending::<()>().await;
            }
        };
        let reached = tokio::select! {
            () = leads => true,
            reached = reached(metrics, ask, &*clock) => reached,
            () = stop.cancelled() => false,
        };
        if reached {
            caught_up.store(true, Ordering::Release);
        }
    });
}

/// Waits until this server has applied the last index that the leader gave to `ask`; false once Raft
/// stops. A new leader is asked again, as an entry that the old one had not committed can be gone.
async fn reached<F: Future<Output = Option<Stats>>>(
    mut metrics: watch::Receiver<RaftMetrics<u128, BasicNode>>,
    ask: impl Fn(String) -> F,
    clock: &dyn Clock,
) -> bool {
    let mut target = None;
    loop {
        let (leader, applied) = {
            let m = metrics.borrow_and_update();
            let leader = m.current_leader.filter(|id| *id != m.id);
            let node = leader.and_then(|id| {
                let node = m.membership_config.membership().get_node(&id)?;
                Some(((m.current_term, id), node.addr.clone()))
            });
            (node, m.last_applied.map_or(0, |id| id.index))
        };
        if let Some((leader, addr)) = leader {
            if let Some((_, index)) = target.filter(|(of, _)| *of == leader) {
                if applied >= index {
                    return true;
                }
            } else {
                // One that no longer leads, or leads without a quorum, does not know all.
                let stats = ask(addr).await;
                let stats = stats.filter(|s| s.last_contact_ns == 0 && s.last_term == leader.0);
                target = stats.map(|s| (leader, s.last_index));
                if target.is_none() {
                    clock.sleep(RETRY).await;
                }
                continue;
            }
        }
        if metrics.changed().await.is_err() {
            return false;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::future::ready;
    use std::sync::Mutex;

    use kiyome_raft::openraft::{CommittedLeaderId, LogId, Membership, StoredMembership};
    use kiyome_testkit::FakeClock;

    use super::*;

    // req: DNSS-002, RFT-003
    #[tokio::test]
    async fn the_index_is_that_of_the_leader_that_is_there() {
        let nodes: BTreeMap<_, _> = (1..=3_u128)
            .map(|id| (id, BasicNode::new(format!("s{id}"))))
            .collect();
        let membership = Membership::new(vec![(1..=3).collect()], nodes);
        let mut m = RaftMetrics::new_initial(1);
        m.membership_config = Arc::new(StoredMembership::new(None, membership));
        let (tx, rx) = watch::channel(m);
        let see = |term, leader, applied| {
            tx.send_modify(|m| {
                (m.current_term, m.current_leader) = (term, leader);
                m.last_applied = Some(LogId::new(CommittedLeaderId::new(term, 2), applied));
            });
        };
        let answers = Mutex::new(Vec::new());
        let answer = |of: &str, contact, term, index| {
            let stats = Stats {
                last_contact_ns: contact,
                last_index: index,
                last_term: term,
            };
            answers.lock().unwrap().push((of.to_owned(), Some(stats)));
        };
        let clock = FakeClock::default();
        let ask = |addr: String| {
            let mut answers = answers.lock().unwrap();
            let (of, stats) = answers.pop().expect("one more question");
            assert_eq!(of, addr);
            ready(stats)
        };
        let mut waits = Box::pin(reached(rx, ask, &clock));
        let mut done = || {
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            waits.as_mut().poll(&mut cx)
        };
        // Nobody is asked without a leader, and not this server itself.
        assert!(done().is_pending());
        see(3, Some(1), 5);
        assert!(done().is_pending());
        // Not all is there yet.
        answer("s2", 0, 4, 10);
        see(4, Some(2), 9);
        assert!(done().is_pending());
        // Its leader is gone, and with it what the index was worth.
        see(4, None, 10);
        assert!(done().is_pending());
        // The next one leads no more, or in another term than this server knows; then it does.
        answer("s3", 0, 5, 12);
        answer("s3", 0, 6, 11);
        answer("s3", 1, 5, 11);
        see(5, Some(3), 11);
        for _ in 0..2 {
            assert!(done().is_pending());
            clock.advance(RETRY);
        }
        assert!(done().is_pending());
        see(5, Some(3), 12);
        assert!(done().is_ready());
        assert!(answers.lock().unwrap().is_empty());
    }

    // req: DNSS-002
    #[tokio::test]
    async fn without_raft_it_ends() {
        let (tx, rx) = watch::channel(RaftMetrics::new_initial(1));
        drop(tx);
        let clock = FakeClock::default();
        assert!(!reached(rx, |_| ready(None), &clock).await);
    }
}
