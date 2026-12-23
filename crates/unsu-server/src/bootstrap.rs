//! `bootstrap_expect` (`server.md` §3; rulings M4d-Q24, Q34): a server waits for the expected
//! number of unsu servers, asks each of them for its Raft peers, and initialises Raft with
//! every one of them as a voter.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use kiyome_codec::Options;
use kiyome_core::Clock;
use kiyome_gossip::MemberStatus;
use tokio::sync::broadcast::{self, error::RecvError};
use tracing::{error, info, warn};
use unsu_structs::DCSpecificRequest;

use crate::gossip::GossipEvent;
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

/// What [`expect`] runs with.
pub(crate) struct ExpectCtx {
    pub(crate) server: Server,
    pub(crate) lan: Arc<dyn Members>,
    /// The LAN events, subscribed before the pool could see a join.
    pub(crate) events: broadcast::Receiver<GossipEvent>,
    /// `bootstrap_expect`, 2 or more.
    pub(crate) expect: u32,
    pub(crate) clock: Arc<dyn Clock>,
}

/// Runs `server.md` §3 steps 1 to 5 now and on each LAN join of a valid unsu server, until one
/// attempt bootstraps or disables bootstrap mode. A lost event counts as a join.
pub(crate) async fn expect(mut ctx: ExpectCtx) {
    let dc = ctx.server.0.config.datacenter.clone();
    while !attempt(&ctx, &dc).await {
        loop {
            match ctx.events.recv().await {
                Ok(GossipEvent::Join(m))
                    if matches!(server_member(&m, &dc), Some(ServerMember::Unsu { .. })) =>
                {
                    break;
                }
                Ok(_) => {}
                Err(RecvError::Lagged(_)) => break,
                Err(RecvError::Closed) => return,
            }
        }
    }
}

/// One pass of `server.md` §3; true once bootstrap mode is over.
async fn attempt(ctx: &ExpectCtx, dc: &str) -> bool {
    // Step 1.
    if ctx.server.raft_data().await {
        info!("Raft data found, disabling bootstrap mode"); // server.md §3
        return true;
    }
    // Step 2: Go servers and malformed members are no servers here (rulings M4d-Q10, Q19).
    let mut servers: BTreeMap<u128, (String, String)> = BTreeMap::new();
    for m in ctx.lan.members() {
        if m.status != MemberStatus::Alive {
            continue;
        }
        let Some(ServerMember::Unsu {
            id,
            addr,
            bootstrap,
            expect,
            ..
        }) = server_member(&m, dc)
        else {
            continue;
        };
        if expect.is_some_and(|e| e != 0 && e != ctx.expect) {
            // server.md §3
            error!(
                member = m.name,
                "Member has a conflicting expect value. All nodes should expect the same number."
            );
            return false;
        }
        if bootstrap {
            warn!(
                member = m.name,
                "Member has bootstrap mode. Expect disabled."
            ); // server.md §3
            return true;
        }
        servers.insert(id, (m.name, addr));
    }
    // Step 3.
    if servers.len() < ctx.expect as usize {
        return false;
    }
    // Step 4.
    let me = ctx.server.metrics().borrow().id;
    for (id, (name, addr)) in &servers {
        if *id == me {
            continue;
        }
        match peers(ctx, dc, addr).await {
            Some(p) if !p.is_empty() => {
                // server.md §3
                info!(
                    server = name,
                    "Existing Raft peers reported by server, disabling bootstrap mode"
                );
                return true;
            }
            Some(_) => {}
            None => {
                // unsu text
                warn!(
                    server = name,
                    "no Status.Peers answer from a server: bootstrap waits for the next join"
                );
                return false;
            }
        }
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
    true
}

/// The Raft peers the server at `addr` reports, asked up to four times with the pauses of
/// [`PEERS_PAUSES`], each call within `performance.rpc_hold_timeout` (ruling M4d-Q24); `None`
/// when it never answered.
async fn peers(ctx: &ExpectCtx, dc: &str, addr: &str) -> Option<Vec<String>> {
    let req = DCSpecificRequest {
        datacenter: dc.to_owned(),
        ..DCSpecificRequest::default()
    };
    let body = kiyome_codec::to_vec_with(&req, Options::consul()).ok()?;
    let hold = ctx.server.0.config.performance.rpc_hold_timeout;
    let mut pauses = PEERS_PAUSES.iter();
    loop {
        let reply = ctx
            .server
            .0
            .forward
            .call_to(addr, "Status.Peers", &body, hold);
        if let Ok(p) = reply.await.map(|r| kiyome_codec::from_slice(&r)) {
            return p.ok();
        }
        ctx.clock.sleep(*pauses.next()?).await;
    }
}
