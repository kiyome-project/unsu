//! `Internal.KeyringOperation`: the keys of the gossip pools, listed and changed by queries to all their
//! members (agent-operations.md §8; rulings M13-Q5, Q6, Q19).
//!
//! No error text and no log line here holds a key (SEC-004).

use std::collections::{BTreeMap, BTreeSet};
use std::net::IpAddr;
use std::sync::Arc;

use indexmap::IndexMap;
use kiyome_gossip::{KeyOp, KeyReport, KeyringError, MemberStatus, SecretKey};
use kiyome_rpc::{ErrorReply, Reply};
use tokio::sync::{Mutex, Semaphore};
use unsu_config::Config;
use unsu_rpc::{KEYRING_BUSY, KEYRING_SILENT, Method, encode_reply};
use unsu_structs::{KeyringRequest, KeyringResponse, KeyringResponses, base64};

use crate::Server;
use crate::gossip::key_queries_need;
use crate::gossip_view::{Gossip, NO_POOL, View};

/// How many operations one server has at once (unsu value): one runs, 8 wait.
const PLACES: usize = 9;

// agent-operations.md §8.1
const KEY_SIZE: &str = "key size must be 16, 24 or 32 bytes";
const NOT_FOUND: &str = "requested key is not in the keyring";
const PRIMARY: &str = "removing the primary key is not allowed";

/// Why an operation over RPC is refused (ruling M13-Q19d). unsu text
pub(crate) const NOT_A_MEMBER: &str = "unsu: the gossip keys are only for members of the gossip pools, by their address there; with tls.internal_rpc.verify_incoming = true on this server they are for whoever has a certificate";

/// Who may ask the pools: one operation after the other, as two at once would mix their steps.
pub(crate) struct Turns {
    places: Arc<Semaphore>,
    running: Arc<Mutex<()>>,
}

impl Default for Turns {
    fn default() -> Self {
        Self {
            places: Arc::new(Semaphore::new(PLACES)),
            running: Arc::default(),
        }
    }
}

impl Server {
    /// Sets the pools that keyring operations ask; once, when they run.
    pub(crate) fn keyrings_from(&self, gossip: Gossip) {
        let _ = self.0.gossip.set(gossip);
    }

    /// Whether `peer` may have the keys without a certificate, and change them.
    // ruling: M13-Q19d
    pub(crate) fn gives_keys_to(&self, peer: IpAddr) -> bool {
        let peer = peer.to_canonical();
        let pools = || {
            let gossip = self.0.gossip.get();
            [false, true].map(|wan| gossip.and_then(|g| g.pool(wan)))
        };
        self.0.config.compat_mode
            || peer.is_loopback()
            || pools().iter().flatten().any(|p| {
                let mut members = p.members().into_iter();
                members.any(|m| is_at(m.status, m.addr.ip(), peer))
            })
            || unsu_sys::is_own(peer)
    }

    /// Once it has begun it goes to its end, also if nobody waits for the answer any more: a key must not be
    /// half installed for that. One that still waits for its turn does not begin then.
    pub(crate) async fn keyring_operation(&self, request: &KeyringRequest) -> Reply {
        let turns = Arc::clone(&self.0.keyrings);
        let place = Arc::clone(&turns.places).try_acquire_owned();
        let place = place.map_err(|_| ErrorReply::from(KEYRING_BUSY))?;
        let gossip = self.0.gossip.get().cloned().unwrap_or_default();
        let (config, request) = (Arc::clone(&self.0.config), request.clone());
        // unsu text
        let ends =
            || ErrorReply::from("unsu: the server stops; the change may have been made in part");
        let turn = Arc::clone(&turns.running).lock_owned();
        let turn = self.0.stop.run_until_cancelled(turn).await;
        let turn = turn.ok_or_else(ends)?;
        let work = async move {
            let _held = (place, turn);
            operate(&gossip, &config, &request).await
        };
        // The pools stop after the server, which waits for these tasks.
        let work = self.0.stop.clone().run_until_cancelled_owned(work);
        let done = self.0.raft_requests.spawn(work).await;
        let rows = done.ok().flatten().ok_or_else(ends)?;
        let reply = KeyringResponses {
            responses: Some(rows.map_err(ErrorReply::from)?),
            ..KeyringResponses::default()
        };
        encode_reply(Method::InternalKeyringOperation, &reply)
    }
}

/// Whether a member with this state and the address `member` is in the pool and at `ip`, a canonical one. Who has
/// failed is not: somebody else can have his address by now.
fn is_at(status: MemberStatus, member: IpAddr, ip: IpAddr) -> bool {
    matches!(status, MemberStatus::Alive | MemberStatus::Leaving) && member.to_canonical() == ip
}

/// What the pools said, or why one was not asked.
struct Said {
    wan: Option<Result<KeyReport, String>>,
    lan: Result<KeyReport, String>,
}

impl Said {
    fn all(&self) -> impl Iterator<Item = &Result<KeyReport, String>> {
        self.wan.iter().chain([&self.lan])
    }

    fn all_mut(&mut self) -> impl Iterator<Item = &mut Result<KeyReport, String>> {
        self.wan.iter_mut().chain([&mut self.lan])
    }

    fn rows(self, dc: &str, with_keys: bool) -> Vec<KeyringResponse> {
        let wan = self.wan.map(|said| row(said, true, dc, with_keys));
        let lan = row(self.lan, false, dc, with_keys);
        // agent-operations.md §8.2: the WAN pool comes first.
        wan.into_iter().chain([lan]).collect()
    }
}

/// Asks the WAN pool, then the LAN pool. Only the LAN pool for `LocalOnly`, and when another datacenter asks.
async fn operate(
    gossip: &Gossip,
    config: &Config,
    request: &KeyringRequest,
) -> Result<Vec<KeyringResponse>, String> {
    let make: Option<fn(SecretKey) -> KeyOp> = match &*request.operation {
        "list" => None,
        "install" => Some(KeyOp::Install),
        "use" => Some(KeyOp::Use),
        "remove" => Some(KeyOp::Remove),
        // unsu text
        _ => {
            return Err(
                "unsu: the keyring operation is none of list, install, use and remove".into(),
            );
        }
    };
    let lan = gossip.pool(false).ok_or(NO_POOL)?;
    let wan = gossip.pool(true);
    let wan = wan.filter(|_| !request.local_only && !request.forwarded);
    let dc = &*config.datacenter;
    let others = wan.iter().flat_map(|wan| datacenters(&**wan, dc));
    let others: BTreeSet<String> = others.collect();
    let other = |error: &str| {
        let error = error.to_owned();
        others.iter().map(move |dc| KeyringResponse {
            datacenter: dc.clone(),
            error: error.clone(),
            ..KeyringResponse::default()
        })
    };
    let op = match make {
        None => KeyOp::List,
        Some(make) => match base64(request.key.as_bytes()).map(SecretKey::try_from) {
            Ok(Ok(key)) => make(key),
            // As recorded, but without a query: each node would say this.
            Ok(Err(_)) => {
                let is_use = request.operation == "use";
                let why = if is_use { NOT_FOUND } else { KEY_SIZE };
                let said = Said {
                    wan: wan.map(|wan| Ok(all_refuse(&*wan, why))),
                    lan: Ok(all_refuse(&*lan, why)),
                };
                let rows = said.rows(dc, false).into_iter();
                return Ok(rows.chain(other(NOT_ASKED)).collect());
            }
            Err(at) => {
                let why = format!("illegal base64 data at input byte {at}");
                let said = Said {
                    wan: wan.map(|_| Err(why.clone())),
                    lan: Err(why.clone()),
                };
                let rows = said.rows(dc, false).into_iter();
                return Ok(rows.chain(other(&why)).collect());
            }
        },
    };
    let need = key_queries_need(config);
    let ask = async |pool: &dyn View, op: &KeyOp| {
        if !pool.is_encrypted() {
            return Ok(all_refuse(pool, &KeyringError::Empty.to_string()));
        }
        if !need.is_empty() {
            // ruling: M13-Q19c; unsu text
            let need = need.join(", ");
            return Err(format!("unsu: this agent asks for no keys without {need}"));
        }
        let asked = pool.key_op(op.clone(), request.relay_factor).await;
        asked.map_err(|e| e.to_string())
    };
    let of_wan = async |op| match &wan {
        Some(wan) => Some(ask(&**wan, op).await),
        None => None,
    };
    let mut listed = None;
    if matches!(op, KeyOp::Use(_) | KeyOp::Remove(_)) {
        let (wan, lan) = tokio::join!(of_wan(&KeyOp::List), ask(&*lan, &KeyOp::List));
        listed = Some(Said { wan, lan });
    }
    let refused = listed.as_mut().is_some_and(|said| is_refused(&op, said));
    let is_partial = refused && listed.as_ref().is_some_and(would_do);
    let said = match listed {
        Some(said) if refused => said,
        listed => {
            // Not at once: the WAN pool comes first.
            let mut said = Said {
                wan: of_wan(&op).await,
                lan: ask(&*lan, &op).await,
            };
            if let Some(listed) = listed {
                still_silent(&mut said, listed);
            }
            said
        }
    };
    let mut rows = said.rows(dc, op == KeyOp::List);
    for row in rows
        .iter_mut()
        .filter(|row| is_partial && !row.error.is_empty())
    {
        // unsu text: else it would read as done by the others.
        row.error.push_str("; nothing was changed");
    }
    Ok(rows.into_iter().chain(other(NOT_ASKED)).collect())
}

/// Whether some node would have done what others refuse.
fn would_do(refused: &Said) -> bool {
    let mut replies = refused.all().flatten().flat_map(|r| r.replies.values());
    replies.any(|reply| reply.ok)
}

/// Of a datacenter that is known from the WAN pool only. unsu text
const NOT_ASKED: &str =
    "unsu: not asked, as unsu does not reach other datacenters yet; ask an agent there";

/// The other datacenters in the WAN pool.
fn datacenters(wan: &dyn View, own: &str) -> Vec<String> {
    let members = wan.members().into_iter();
    let here = members.filter(|m| m.status != MemberStatus::Left);
    let dcs = here.filter_map(|mut m| m.tags.remove("dc"));
    dcs.filter(|dc| dc != own).collect()
}

/// As if each living member had refused.
fn all_refuse(pool: &dyn View, why: &str) -> KeyReport {
    let members = pool.members().into_iter();
    let alive = members.filter(|m| m.status == MemberStatus::Alive);
    let mut report = KeyReport::default();
    for m in alive {
        why.clone_into(&mut report.replies.entry(m.name).or_default().message);
    }
    report.nodes = report.replies.len();
    report
}

/// Names those who did not answer to the list in the answers to the change too: one that failed meanwhile was not
/// asked for it.
fn still_silent(said: &mut Said, listed: Said) {
    let listed = listed.wan.into_iter().chain([listed.lan]);
    for (said, listed) in said.all_mut().zip(listed) {
        let (Ok(said), Ok(listed)) = (said, listed) else {
            continue;
        };
        for node in listed.silent {
            if !said.replies.contains_key(&node) && !said.silent.contains(&node) {
                said.silent.push(node);
                said.nodes += 1;
            }
        }
    }
}

/// Whether some member stands against `op`, as the keys that it `listed` say, or its pool cannot be asked; its
/// answer is then the refusal. Nobody is to be asked for `op` then: done at some nodes only, it can part the pool.
/// A silent node stands against nothing.
// ruling: M13-Q19b
fn is_refused(op: &KeyOp, listed: &mut Said) -> bool {
    let replies = listed
        .all_mut()
        .flatten()
        .flat_map(|r| r.replies.values_mut());
    for reply in replies {
        let why = match op {
            KeyOp::Use(key) if !reply.keys.contains(key) => NOT_FOUND,
            KeyOp::Remove(key) if reply.primary.as_ref() == Some(key) => PRIMARY,
            _ => continue,
        };
        if reply.ok {
            reply.ok = false;
            why.clone_into(&mut reply.message);
        }
    }
    let mut replies = listed.all().flatten().flat_map(|r| r.replies.values());
    listed.all().any(Result::is_err) || replies.any(|reply| !reply.ok)
}

/// The answer of a pool.
fn row(said: Result<KeyReport, String>, wan: bool, dc: &str, with_keys: bool) -> KeyringResponse {
    let mut row = KeyringResponse {
        wan,
        datacenter: dc.to_owned(),
        keys: Some(IndexMap::new()),
        messages: Some(IndexMap::new()),
        ..KeyringResponse::default()
    };
    let report = match said {
        Ok(report) => report,
        Err(error) => {
            row.error = error;
            return row;
        }
    };
    let (mut keys, mut primary) = (BTreeMap::new(), BTreeMap::new());
    let (mut messages, mut done) = (BTreeMap::new(), 0);
    for (node, reply) in report.replies {
        if !reply.ok {
            messages.insert(node, reply.message);
            continue;
        }
        done += 1;
        // agent-operations.md §8.2: after a change all have the empty one.
        let text = |key: &SecretKey| key.to_base64().to_string();
        let sealing = reply.primary.as_ref().filter(|_| with_keys);
        *primary
            .entry(sealing.map(text).unwrap_or_default())
            .or_default() += 1;
        for key in reply.keys.iter().filter(|_| with_keys) {
            *keys.entry(text(key)).or_default() += 1;
        }
    }
    let all = report.nodes;
    if !messages.is_empty() {
        row.error = format!("{}/{all} nodes reported failure", messages.len());
    } else if done < all {
        row.error = format!("{done}/{all} nodes reported success");
    }
    // ruling: M13-Q6
    let silent = report.silent.into_iter();
    messages.extend(silent.map(|node| (node, KEYRING_SILENT.to_owned())));
    row.num_nodes = i64::try_from(all).unwrap_or(i64::MAX);
    row.keys = Some(keys.into_iter().collect());
    row.primary_keys = Some(primary.into_iter().collect());
    row.messages = Some(messages.into_iter().collect());
    row
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::support::{Cluster, NodeOpts, host, sim};

    // req: SEC-002 (ruling M13-Q19d)
    #[test]
    fn whom_a_server_gives_keys() {
        let mut sim = sim(60);
        let opts = NodeOpts {
            n: 1,
            ..NodeOpts::default()
        };
        let c = Cluster::start_nodes(&mut sim, &opts);
        sim.client("test", async move {
            c.started().await?;
            let server = c.server(1).unwrap();
            let member = turmoil::lookup(host(1));
            for (ip, is) in [
                ("127.0.0.1".to_owned(), true),
                ("::1".to_owned(), true),
                ("::ffff:127.0.0.1".to_owned(), true),
                (member.to_string(), true),
                (format!("::ffff:{member}"), true),
                ("192.0.2.1".to_owned(), false),
                ("::ffff:192.0.2.1".to_owned(), false),
            ] {
                assert_eq!(server.gives_keys_to(ip.parse()?), is, "{ip}");
            }
            Ok(())
        });
        sim.run().unwrap();
    }

    // req: SEC-002 (ruling M13-Q19d)
    #[test]
    fn who_is_in_a_pool() {
        for (status, member, ip, is) in [
            (MemberStatus::Alive, "192.0.2.1", "192.0.2.1", true),
            (MemberStatus::Alive, "192.0.2.1", "192.0.2.2", false),
            (MemberStatus::Alive, "::ffff:192.0.2.1", "192.0.2.1", true),
            (MemberStatus::Alive, "2001:db8::1", "2001:db8::1", true),
            (MemberStatus::Failed, "192.0.2.1", "192.0.2.1", false),
            (MemberStatus::Leaving, "192.0.2.1", "192.0.2.1", true),
            (MemberStatus::Left, "192.0.2.1", "192.0.2.1", false),
            (MemberStatus::None, "192.0.2.1", "192.0.2.1", false),
        ] {
            let at = is_at(status, member.parse().unwrap(), ip.parse().unwrap());
            assert_eq!(at, is, "{status:?} {member} {ip}");
        }
    }
}
