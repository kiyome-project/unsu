//! Answers a packet with what the servers know. All goes through [`Upstream::call`], but for the names
//! of addresses at a server (ruling: M6-Q3), and for what the cache has (ruling: M12-Q17).

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::{Arc, OnceLock, PoisonError};
use std::time::Duration;

use hickory_proto::op::{Message, Query, ResponseCode};
use hickory_proto::rr::{Name, RData, RecordType};
use kiyome_core::Env;
use kiyome_gotypes::duration::parse_go_signed;
use serde::de::DeserializeOwned;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout};
use unsu_agent::{Ask, Cache, Control, Failed, Hit, Upstream};
use unsu_config::{Config, Live};
use unsu_rpc::{FORWARDED, Request};
use unsu_server::{Permit, Rare, RawReply, Server, with_places};
use unsu_state::{Reader, Snapshot, Table, TableIndexFor as _};
use unsu_structs::{
    CheckServiceNode, DCSpecificRequest, IndexedCheckServiceNodes, IndexedNodeServices,
    IndexedNodes, IndexedServiceNodes, NodeSpecificRequest, PreparedQueryExecuteRequest,
    PreparedQueryExecuteResponse, QuerySource, ServiceSpecificRequest,
};

use crate::answer::{Answering, Found, answer, seconds};
use crate::kept::{Questions, Shared};
use crate::lookup::{BadDomain, Lookup, Zone, lookup};
use crate::packet::{Asked, Read, encode, read};
use crate::recurse::{NoAnswer, Question, Recursion, chain, relay};

/// The default of `max_stale` (config.md §5.5).
const MAX_STALE: Duration = Duration::from_hours(87600);

/// The time for a lookup: a little more than the wait for a leader (config.md §5.7). A large reply
/// waits behind the long reads of the API, and what waits holds a place (unsu value; ruling:
/// M6-Q20).
pub(crate) const LOOKUP_TIME: Duration = Duration::from_secs(10);

/// The lookups with long work at a time, as those with a large reply, once for UDP and once for TCP:
/// half of the places, so that they leave the others to small names (unsu value; ruling: M6-Q20).
const LONG_LOOKUPS: usize = 8;

/// How often the names of addresses are read again at most (ruling: M6-Q14), and how long a client
/// agent keeps an answer after it came (ruling: M9-Q16).
pub(crate) const NAMES_EVERY: Duration = Duration::from_secs(1);

/// What a lookup found, with the permit of a large reply for the rest of the work on it (ruling:
/// M6-Q20); or the server's text.
type Looked = Result<(Found, Permit), String>;

type KeptNodes = [std::sync::Mutex<Option<Shared<Arc<Nodes>>>>; 2];

/// Answers queries from an agent. Clones share it.
#[derive(Clone)]
pub struct Dns(Live<Inner>);

/// Clones share all that is no setting.
#[derive(Clone)]
struct Inner {
    agent: Upstream,
    cache: OnceLock<Cache>,
    config: Arc<Config>,
    zone: Arc<Zone>,
    env: Env,
    names: Arc<Names>,
    /// What a client agent has in place of `names`: the nodes, as the leader and as any server has
    /// them, and what it asks about other addresses and about names that a server lacks.
    nodes: Arc<KeptNodes>,
    /// The last ones of any server.
    last_nodes: Arc<std::sync::Mutex<Option<Arc<Nodes>>>>,
    /// The places for the two lists of nodes, if they are large: a lookup of others that has none
    /// must not be without a list.
    lists: Arc<Semaphore>,
    questions: Arc<Questions>,
    failed: Rare,
    /// The places for long work, of UDP and of TCP.
    long: [Arc<Semaphore>; 2],
    /// `None` without `recursors`.
    recursion: Option<Arc<Recursion>>,
}

fn zone(config: &Config) -> Result<Zone, BadDomain> {
    Zone::new(&config.domain, &config.alt_domain, &config.datacenter)
}

impl Dns {
    /// The DNS of `agent`, which runs with `config`.
    ///
    /// # Errors
    /// A `domain` or `alt_domain` that DNS cannot serve (ruling: M6-Q26).
    pub fn new(
        agent: impl Into<Upstream>,
        config: Arc<Config>,
        env: Env,
    ) -> Result<Self, BadDomain> {
        Ok(Self(Live::from(Inner {
            agent: agent.into(),
            cache: OnceLock::new(),
            zone: zone(&config)?.into(),
            recursion: Recursion::new(&config, env.clone()).map(Arc::new),
            config,
            env,
            names: Arc::default(),
            nodes: Arc::default(),
            last_nodes: Arc::default(),
            lists: Arc::new(Semaphore::new(2)),
            questions: Arc::default(),
            failed: Rare::default(),
            long: [(); 2].map(|()| Arc::new(Semaphore::new(LONG_LOOKUPS))),
        })))
    }

    /// With what the agent keeps, which `dns_config.use_cache` asks for; without it all goes to the servers.
    #[must_use]
    pub fn with_cache(self, cache: Cache) -> Self {
        // The first counts; nobody gives two.
        let _ = self.0.now().cache.set(cache);
        self
    }

    /// Answers from now on by the `dns_config` and the recursors of `config` (ruling: M13-Q13).
    pub fn replace(&self, config: Arc<Config>) {
        let old = self.0.now();
        let recursion = Recursion::new(&config, old.env.clone());
        let recursion = recursion.map(|new| match &old.recursion {
            Some(old) => new.beside(old),
            None => new,
        });
        self.0.set(Inner {
            recursion: recursion.map(Arc::new),
            config,
            ..(*old).clone()
        });
    }

    /// Whether [`Dns::new`] takes `config`, before there is a server.
    ///
    /// # Errors
    /// As [`Dns::new`].
    pub fn check(config: &Config) -> Result<(), BadDomain> {
        zone(config).map(drop)
    }

    /// The reply to `packet`, or none (dns.md §14).
    pub async fn answer(&self, packet: &[u8], client: SocketAddr, tcp: bool) -> Option<Vec<u8>> {
        self.reply(packet, client, tcp, ()).await.0
    }

    /// As [`Dns::answer`], and whether it is a refusal for want of a place, for long work or for
    /// those who wait for a recursor. `place` is what a lookup holds; it goes back before a recursor
    /// is asked (ruling: REC-Q3).
    pub(crate) async fn reply(
        &self,
        packet: &[u8],
        client: SocketAddr,
        tcp: bool,
        place: impl Send,
    ) -> (Option<Vec<u8>>, bool) {
        // What a reload changes meanwhile is for the next packet.
        let inner = self.0.now();
        let recursion = inner.recursion.as_ref();
        let recursion = recursion.filter(|r| r.serves(client.ip()));
        let asked = match read(packet, tcp) {
            Read::Asked(asked) => asked,
            // dns.md §19: without RA, whatever there is to ask.
            Read::Refuse(m) => return (encode(&m, true), false),
            Read::Ignore => return (None, false),
        };
        // A name of unsu's own goes to nobody else, there or not (dns.md §19), nor for DS, which
        // Consul passes on (§19.1; ruling: REC-Q2).
        let is_ours = inner.zone.of(&asked.query.name).is_some();
        let outgoing = recursion.filter(|_| !is_ours);
        let outgoing = outgoing.and_then(|r| Some((r, Question::of(&asked)?)));
        let (dns, env) = (&inner.config.dns, &inner.env);
        let with = Answering {
            dns,
            zone: &inner.zone,
            serial: u32::try_from(env.clock().now().as_second()).unwrap_or_default(),
            rng: &**env.rng(),
        };
        // dns.md §19: a CNAME is followed for all other types that have one in their answer.
        let follows = recursion.filter(|_| asked.query.query_type != RecordType::CNAME);
        let bytes = |mut m: Message| {
            // dns.md §19: in every reply but those to bad packets.
            m.metadata.recursion_available = recursion.is_some();
            encode(&m, !dns.disable_compression)
        };
        let reply = |found| {
            let of_node = matches!(found, Found::Node(_));
            let m = answer(&asked, found, &with);
            let hosts = follows.map(|_| inner.hosts(&m)).unwrap_or_default();
            if let (Some(recursion), false) = (follows, hosts.is_empty()) {
                let ttl = m.answers.first().filter(|_| !of_node).map(|r| r.ttl);
                return Next::Follow(recursion, Box::new(m), hosts, ttl);
            }
            Next::Done(bytes(m))
        };
        // Its type is left out of the caller's, which else grows past what the compiler looks through.
        let work: Pin<Box<dyn Future<Output = Next<'_>> + Send + '_>> = Box::pin(async {
            let (found, permit) = inner.find(&asked, client).await;
            match &outgoing {
                Some(outgoing) if matches!(found, Found::Outside | Found::Nothing) => {
                    Next::Relay(outgoing)
                }
                _ => permit.run(|| reply(found)),
            }
        });
        let [of_udp, of_tcp] = &inner.long;
        let places = Arc::clone(if tcp { of_tcp } else { of_udp });
        let (recursion, question) = match with_places(places, work).await {
            Some(Next::Done(reply)) => return (reply, false),
            Some(Next::Follow(recursion, mut m, hosts, ttl)) => {
                drop(place);
                let follow = inner.follow(recursion, &mut m, &asked, hosts, ttl, client.ip());
                Box::pin(follow).await;
                return (bytes(*m), false);
            }
            Some(Next::Relay(outgoing)) => outgoing,
            None => {
                // unsu text
                let failed = inner.failed(&asked, "too many lookups with long work");
                return (bytes(answer(&asked, failed, &with)), true);
            }
        };
        drop(place);
        // Apart, as few tasks need its room.
        match Box::pin(recursion.ask(question, client.ip())).await {
            Ok(answer) => (Some(relay(&asked, &answer)), false),
            Err(why) => {
                inner.log_no_place(&asked, why);
                // dns.md §19: without AA, unlike a lookup that fails.
                let mut m = answer(&asked, Found::Outside, &with);
                m.metadata.response_code = ResponseCode::ServFail;
                (bytes(m), why == NoAnswer::NoPlace)
            }
        }
    }
}

impl Inner {
    /// Puts what the recursors know of `hosts` into `m` (dns.md §19.4): after a CNAME, or beside SRV,
    /// with the TTL `ttl` unless they keep their own. One that they do not know stands alone (§19).
    async fn follow(
        &self,
        recursion: &Arc<Recursion>,
        m: &mut Message,
        asked: &Asked,
        hosts: Vec<Name>,
        ttl: Option<u32>,
        client: IpAddr,
    ) {
        let mut chains = JoinSet::new();
        for host in hosts {
            let (recursion, mut asked) = (Arc::clone(recursion), asked.clone());
            asked.query = Query::query(host, RecordType::A);
            // dns.md §19.4: a client that asks without RD needs the addresses as well.
            asked.rd = true;
            asked.dnssec_ok = false;
            chains.spawn(async move {
                let question = Question::of(&asked).ok_or(NoAnswer::Failed)?;
                let answer = recursion.ask(&question, client).await?;
                // It tells of an answer that is longer than was asked for.
                Ok(chain(&relay(&asked, &answer), &asked.query.name))
            });
        }
        let is_srv = asked.query.query_type == RecordType::SRV;
        let compress = !self.config.dns.disable_compression;
        while let Some(chain) = chains.join_next().await {
            let (mut chain, mut is_cut) = match chain {
                Ok(Ok(chain)) => chain,
                Ok(Err(why)) => {
                    self.log_no_place(asked, why);
                    continue;
                }
                Err(_) => continue,
            };
            let section = if is_srv {
                &mut m.additionals
            } else {
                &mut m.answers
            };
            let before = section.len();
            if let Some(ttl) = ttl {
                for record in &mut chain {
                    record.ttl = ttl;
                }
            }
            chain.retain(|r| !section.contains(r));
            section.append(&mut chain);
            if encode(m, compress).is_none_or(|bytes| bytes.len() > asked.room()) {
                let section = if is_srv {
                    &mut m.additionals
                } else {
                    &mut m.answers
                };
                section.truncate(before);
                is_cut = true;
            }
            m.metadata.truncation |= is_cut && !is_srv;
        }
    }
}

/// The most host names of an answer that are followed (unsu value; ruling: REC-Q10; dns.md
/// §19.4 has no limit).
const HOSTS: usize = 8;

/// What comes after a lookup.
enum Next<'a> {
    /// The reply.
    Done(Option<Vec<u8>>),
    /// The question goes to the recursors.
    Relay(&'a (&'a Arc<Recursion>, Question)),
    /// The host names in the reply go there, and what is found gets this TTL.
    Follow(&'a Arc<Recursion>, Box<Message>, Vec<Name>, Option<u32>),
}

impl Inner {
    async fn find(self: &Arc<Self>, asked: &Asked, client: SocketAddr) -> (Found, Permit) {
        let name = &asked.query.name;
        let lookup = lookup(name, &self.zone);
        if asked.query.query_type == RecordType::AXFR && lookup != Lookup::Outside {
            return (Found::Transfer, Permit::default());
        }
        let of_servers = self.is_of_servers(asked);
        // Before the lookup, which then sees all that this stands for. A name that cannot exist is
        // denied at any time.
        let can_deny = (lookup == Lookup::Unknown && !of_servers)
            || match &self.agent {
                Upstream::Server(server) => server.caught_up(),
                // The leader is asked before.
                Upstream::Client(_) => true,
            };
        let wanted = (!of_servers).then_some(&lookup);
        let confirmed = async {
            let stale = self.config.dns.allow_stale;
            let looked = self.look(wanted, client, stale).await?;
            match &self.agent {
                // ruling: M9-Q16: the server that was asked may lack what the leader has. For an
                // address `reverse_asked` has asked it.
                Upstream::Client(_)
                    if stale && is_missing(&looked.0) && !matches!(lookup, Lookup::Reverse(_)) =>
                {
                    let (denial, permit) = looked;
                    // Whoever has a permit waits for nothing.
                    drop(permit);
                    let (inner, key) = (Arc::clone(self), wanted.map(Lookup::folded));
                    let (question, name) = (key.clone(), name.clone());
                    let ask = async move {
                        let looked = inner.look(key.as_ref(), client, false).await?;
                        Ok((!is_missing(&looked.0)).then_some(name))
                    };
                    let known = self.questions.get(question, client.ip(), Box::pin(ask));
                    if known.await?.is_none() {
                        return Ok((denial, Permit::default()));
                    }
                    // Too large to be kept.
                    self.look(wanted, client, false).await
                }
                Upstream::Client(_) | Upstream::Server(_) => Ok(looked),
            }
        };
        let looked = timeout(LOOKUP_TIME, confirmed).await;
        // unsu text
        let looked = looked.unwrap_or_else(|_| Err("no answer within 10 s".into()));
        // Consul denies it: dns.md §15.1; ruling: M8-Q9. unsu text
        let looked = looked.and_then(|(found, permit)| match found {
            found if !can_deny && is_missing(&found) => {
                Err("the server is still catching up".into())
            }
            found => Ok((found, permit)),
        });
        looked.unwrap_or_else(|problem| (self.failed(asked, &problem), Permit::default()))
    }

    /// Finds `wanted`, or the servers.
    async fn look(
        self: &Arc<Self>,
        wanted: Option<&Lookup>,
        client: SocketAddr,
        stale: bool,
    ) -> Looked {
        if let Some(lookup) = wanted {
            return self.look_up(lookup, client, stale).await;
        }
        // dns.md §5
        let servers = self.service("consul", None, false, client, stale).await;
        servers.map(|(nodes, permit)| (Found::Servers(Some(nodes)), permit))
    }

    fn is_of_servers(&self, asked: &Asked) -> bool {
        matches!(asked.query.query_type, RecordType::SOA | RecordType::NS)
            && self.zone.of(&asked.query.name).is_some()
    }

    /// The host names in the answers of `m` that may be followed: none under a domain of unsu's own.
    fn hosts(&self, m: &Message) -> Vec<Name> {
        let mut hosts = Vec::new();
        for record in &m.answers {
            let host = match &record.data {
                RData::CNAME(to) => &to.0,
                RData::SRV(to) => &to.target,
                _ => continue,
            };
            if hosts.len() < HOSTS && self.zone.of(host).is_none() && !hosts.contains(host) {
                hosts.push(host.clone());
            }
        }
        hosts
    }

    fn log_no_place(&self, asked: &Asked, why: NoAnswer) {
        if why == NoAnswer::NoPlace {
            // unsu text
            self.failed(asked, "too many queries wait for recursors");
        }
    }

    /// What a lookup that fails finds.
    fn failed(&self, asked: &Asked, problem: &str) -> Found {
        // ruling: M6-Q10. unsu text; the reason can hold the name asked.
        if let Some(left_out) = self.failed.due() {
            tracing::warn!(
                left_out,
                "a DNS lookup failed; the reason is logged at debug"
            );
        }
        tracing::debug!("a DNS lookup failed: {problem}");
        if self.is_of_servers(asked) {
            Found::Servers(None)
        } else {
            Found::Failed
        }
    }

    async fn look_up(self: &Arc<Self>, lookup: &Lookup, client: SocketAddr, stale: bool) -> Looked {
        let found = match lookup {
            Lookup::Node(name) => return self.node(name, client, stale).await,
            // dns.md §21
            Lookup::Service { name, .. } if name.is_empty() => Found::Failed,
            Lookup::Service { name, tag } => {
                let only_passing = self.config.dns.only_passing;
                let tag = tag.as_deref();
                let found = self.service(name, tag, only_passing, client, stale);
                let (nodes, permit) = found.await?;
                let found = Found::Instances {
                    service: name.clone(),
                    ttl: None,
                    ordered: false,
                    nodes,
                };
                return Ok((found, permit));
            }
            Lookup::Query(name) => return self.query(name, client, stale).await,
            Lookup::Reverse(ip) => match self.agent.server() {
                Some(server) => self.reverse(server, *ip).await?,
                // Apart, as few tasks need its room.
                None => Box::pin(self.reverse_asked(*ip, client, stale)).await?,
            },
            Lookup::Address(ip) => Found::Address(*ip),
            Lookup::Virtual => Found::Empty,
            Lookup::Unknown => Found::Nothing,
            Lookup::Outside => Found::Outside,
        };
        Ok((found, Permit::default()))
    }

    async fn node(&self, name: &str, client: SocketAddr, stale: bool) -> Looked {
        let request = |allow_stale| {
            Request::CatalogNodeServices(Box::new(NodeSpecificRequest {
                datacenter: self.config.datacenter.clone(),
                node: name.to_owned(),
                allow_stale,
                ..NodeSpecificRequest::default()
            }))
        };
        let age = |r: &IndexedNodeServices| (r.known_leader, r.last_contact);
        // The services are freed.
        let node = |reply: IndexedNodeServices, permit: &Permit| {
            permit.run(|| reply.node_services.and_then(|n| n.node))
        };
        // At a server nothing follows (ruling: M12-Q15).
        let cache = self.cache(stale).filter(|_| self.agent.server().is_none());
        let kept = cache.and_then(|c| c.followed(request(true), self.config.dns.max_stale));
        if let Some(kept) = kept {
            let (reply, permit) = decoded(kept).await?;
            if !self.is_old(age(&reply))
                && let Some(node) = node(reply, &permit)
            {
                return Ok((Found::Node(node), permit));
            }
        }
        let (reply, permit) = self.read(client, stale, request, age).await?;
        let Some(node) = node(reply, &permit) else {
            return Ok((Found::Nothing, permit));
        };
        if let Some(cache) = cache {
            cache.follow(request(true));
        }
        Ok((Found::Node(node), permit))
    }

    /// The instances of a service with `tag` that are not critical, or that pass all their checks.
    async fn service(
        &self,
        name: &str,
        tag: Option<&str>,
        only_passing: bool,
        client: SocketAddr,
        stale: bool,
    ) -> Result<(Vec<CheckServiceNode>, Permit), String> {
        let of = |allow_stale| ServiceSpecificRequest {
            datacenter: self.config.datacenter.clone(),
            service_name: name.to_owned(),
            // ruling: M4c-Q127
            health_filter_type: if only_passing { 2 } else { 1 },
            allow_stale,
            ..ServiceSpecificRequest::default()
        };
        let with_tag = |mut nodes: Vec<CheckServiceNode>, permit: &Permit| {
            if let Some(tag) = tag {
                // dns.md §21
                let has_tag = |n: &CheckServiceNode| {
                    let mut tags = n.service.iter().flat_map(|s| s.tags.iter().flatten());
                    tags.any(|t| t.eq_ignore_ascii_case(tag))
                };
                permit.run(|| nodes.retain(has_tag));
            }
            nodes
        };
        let cache = self.cache(stale);
        if let Some(cache) = cache {
            // Apart, as few tasks need its room.
            let seen = Box::pin(cache.viewed(&of(true), self.config.dns.max_stale)).await;
            if let Some(seen) = seen {
                let nodes = with_tag(seen.nodes, &seen.permit);
                if !nodes.is_empty() {
                    return Ok((nodes, seen.permit));
                }
            }
        }
        let request = |allow_stale| Request::HealthServiceNodes(Box::new(of(allow_stale)));
        let age = |r: &IndexedCheckServiceNodes| (r.known_leader, r.last_contact);
        let (reply, permit) = self.read(client, stale, request, age).await?;
        let nodes = with_tag(reply.nodes.unwrap_or_default(), &permit);
        if let Some(cache) = cache.filter(|_| !nodes.is_empty()) {
            cache.watch(&of(true));
        }
        Ok((nodes, permit))
    }

    /// The cache, where it is asked: with `use_cache`, and not for what it denied, which goes to any
    /// server and then to the leader as without it, so that it denies nothing itself (ruling: M12-Q17).
    fn cache(&self, stale: bool) -> Option<&Cache> {
        let dns = &self.config.dns;
        let cache = self.cache.get().filter(|_| dns.use_cache);
        // The second look is at the leader.
        cache.filter(|_| stale == dns.allow_stale)
    }

    /// The answer to `request` for a prepared query, with `AllowStale`, from the cache; `None` if that
    /// is no answer to rely on.
    async fn query_kept(
        &self,
        cache: &Cache,
        request: Request,
        client: SocketAddr,
        stale: bool,
    ) -> Result<Option<(PreparedQueryExecuteResponse, Permit)>, String> {
        let dns = &self.config.dns;
        let control = Control {
            // With 0 each would ask on its own, and those at the same time are to share a call (ruling:
            // M12-Q4).
            max_age: Some(dns.cache_max_age.max(Duration::from_nanos(1))),
            stale_if_error: Some(dns.max_stale),
        };
        let ask = Ask {
            control,
            ..Ask::default()
        };
        let (reply, hit) = match cache.read(request, ask, client).await {
            Err(e) if !stale && is_no_query(&e) => return Ok(None),
            answer => answer?,
        };
        let (reply, permit) = decoded::<PreparedQueryExecuteResponse>(reply).await?;
        let is_denial = reply.nodes.as_ref().is_none_or(Vec::is_empty);
        // A server that was asked just now is the first of the two looks.
        let is_first_look = stale && hit == Hit::Miss;
        let is_good = !self.is_old((reply.known_leader, reply.last_contact));
        Ok((is_good && (!is_denial || is_first_look)).then_some((reply, permit)))
    }

    async fn query(&self, name: &str, client: SocketAddr, stale: bool) -> Looked {
        let request = |allow_stale| {
            let request = execute(&self.config, name, client, allow_stale);
            Request::PreparedQueryExecute(Box::new(request))
        };
        let age = |r: &PreparedQueryExecuteResponse| (r.known_leader, r.last_contact);
        let kept = match self.cache(stale) {
            // Apart, as few tasks need its room.
            Some(cache) => Box::pin(self.query_kept(cache, request(true), client, stale)).await,
            None => Ok(None),
        };
        let looked = match kept {
            Ok(None) => {
                let read = self.read(client, stale, request, age).await;
                read.map_err(String::from)
            }
            Ok(Some(reply)) => Ok(reply),
            Err(e) => Err(e),
        };
        let (reply, permit) = match looked {
            // ruling: M6-Q10
            Err(e) if is_no_query(&e) => {
                return Ok((Found::Nothing, Permit::default()));
            }
            reply => reply?,
        };
        let ttl = parse_go_signed(&reply.dns.ttl).ok();
        let ttl = ttl.and_then(|nanos| u64::try_from(nanos).ok());
        let found = Found::Instances {
            service: reply.service,
            ttl: ttl.map(|nanos| seconds(Duration::from_nanos(nanos))),
            // The server shuffles them, before `Near` sorts them (ruling M4c-Q128).
            ordered: true,
            nodes: reply.nodes.unwrap_or_default(),
        };
        Ok((found, permit))
    }

    async fn reverse(&self, server: &Server, ip: IpAddr) -> Result<Found, String> {
        let caught_up = server.caught_up();
        let name = self
            .names
            .find(&server.reader(), &self.zone, ip, caught_up)
            .await?;
        Ok(name.map_or(Found::Nothing, Found::Name))
    }

    /// [`Self::reverse`] of a client agent, which has no store and asks a server as Consul does
    /// (`agent.md` §10.1; ruling: M9-Q4), but not for each query (ruling: M9-Q16).
    async fn reverse_asked(
        self: &Arc<Self>,
        ip: IpAddr,
        client: SocketAddr,
        stale: bool,
    ) -> Result<Found, String> {
        if let Some(name) = self.node_at(ip, client, stale).await? {
            return Ok(Found::Name(name));
        }
        let inner = Arc::clone(self);
        let ask = async move {
            match inner.service_at(ip, client, stale).await? {
                None if stale => {}
                name => return Ok(name),
            }
            match inner.node_at(ip, client, false).await? {
                None => inner.service_at(ip, client, false).await,
                name => Ok(name),
            }
        };
        let question = Some(Lookup::Reverse(ip));
        let name = self.questions.get(question, client.ip(), Box::pin(ask));
        Ok(name.await?.map_or(Found::Nothing, Found::Name))
    }

    /// The name of the first node with this address. A read that no server answers leaves those of the last one
    /// from any server, for `max_stale`; what the leader is asked for is never old.
    async fn node_at(
        self: &Arc<Self>,
        ip: IpAddr,
        client: SocketAddr,
        stale: bool,
    ) -> Result<Option<Name>, String> {
        let last = || {
            self.last_nodes
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
        };
        let nodes = {
            let [of_leader, of_any] = &*self.nodes;
            let kept = if stale { of_any } else { of_leader };
            let mut kept = kept.lock().unwrap_or_else(PoisonError::into_inner);
            let now = kept.as_ref().filter(|nodes| nodes.is_kept()).cloned();
            now.unwrap_or_else(|| {
                let inner = Arc::clone(self);
                let ask = async move { inner.nodes(client, stale).await };
                let lists = Some(Arc::clone(&self.lists));
                kept.insert(Shared::ask(lists, None, Box::pin(ask))).clone()
            })
        };
        // unsu text
        let nodes = nodes.get().await;
        let nodes = nodes.unwrap_or_else(|| Err("no place for the list of nodes".into()));
        let nodes = match nodes {
            Ok(nodes) => {
                let mut last = last();
                if stale && last.as_ref().is_none_or(|l| l.read_at < nodes.read_at) {
                    *last = Some(Arc::clone(&nodes));
                }
                nodes
            }
            Err(e) => {
                let last = last().clone().filter(|_| stale);
                let max = self.config.dns.max_stale;
                last.filter(|l| l.read_at.elapsed() <= max).ok_or(e)?
            }
        };
        Ok(nodes.names.get(&ip).cloned())
    }

    async fn nodes(&self, client: SocketAddr, stale: bool) -> Result<Arc<Nodes>, String> {
        let request = |allow_stale| {
            Request::CatalogListNodes(Box::new(DCSpecificRequest {
                datacenter: self.config.datacenter.clone(),
                allow_stale,
                ..DCSpecificRequest::default()
            }))
        };
        let age = |r: &IndexedNodes| (r.known_leader, r.last_contact);
        let (reply, permit) = match self.read(client, stale, request, age).await {
            Ok(read) => read,
            Err(e) => {
                if !e.lost {
                    // A server refuses the list now, so that of before is none (ruling: M12-Q18).
                    let last = self.last_nodes.lock();
                    *last.unwrap_or_else(PoisonError::into_inner) = None;
                }
                return Err(e.text);
            }
        };
        Ok(permit.run(|| {
            let mut names = HashMap::new();
            for node in reply.nodes.into_iter().flatten() {
                let name = self.zone.name(&node.node, "node", &self.zone.domain.name);
                if let (Ok(ip), Some(name)) = (node.address.parse(), name) {
                    names.entry(ip).or_insert(name);
                }
            }
            Arc::new(Nodes {
                names,
                read_at: Instant::now(),
            })
        }))
    }

    /// The name of the first service with this address.
    async fn service_at(
        &self,
        ip: IpAddr,
        client: SocketAddr,
        stale: bool,
    ) -> Result<Option<Name>, String> {
        let request = |allow_stale| {
            Request::CatalogServiceNodes(Box::new(ServiceSpecificRequest {
                datacenter: self.config.datacenter.clone(),
                service_address: ip.to_string(),
                allow_stale,
                ..ServiceSpecificRequest::default()
            }))
        };
        let age = |r: &IndexedServiceNodes| (r.known_leader, r.last_contact);
        let (reply, _permit) = self.read(client, stale, request, age).await?;
        let mut services = reply.service_nodes.iter().flatten();
        let domain = &self.zone.domain.name;
        Ok(services.find_map(|s| self.zone.name(&s.service_name, "service", domain)))
    }

    /// The reply to `request`, which gets `stale` for `AllowStale`; `age` gives its `KnownLeader` and
    /// `LastContact`. One that is too old is read again from the leader (ruling: M6-Q9).
    async fn read<T: DeserializeOwned>(
        &self,
        client: SocketAddr,
        stale: bool,
        request: impl Fn(bool) -> Request,
        age: impl Fn(&T) -> (bool, i64),
    ) -> Result<(T, Permit), Failed> {
        let (reply, permit) = self.ask(client, request(stale)).await?;
        if !(stale && self.is_old(age(&reply))) {
            return Ok((reply, permit));
        }
        // Whoever has a permit waits for nothing.
        permit.run(|| drop(reply));
        drop(permit);
        self.ask(client, request(false)).await
    }

    async fn ask<T: DeserializeOwned>(
        &self,
        client: SocketAddr,
        request: Request,
    ) -> Result<(T, Permit), Failed> {
        // Its type is left out, as that of the work of a query above.
        let reply: Pin<Box<dyn Future<Output = Result<RawReply, Failed>> + Send + '_>> =
            match self.cache.get() {
                // A refusal counts for what is kept too (ruling: M12-Q19).
                Some(cache) => Box::pin(cache.past(request, client)),
                None => Box::pin(self.agent.ask(request, client)),
            };
        Ok(decoded(reply.await?).await?)
    }

    /// Whether an answer with these `KnownLeader` and `LastContact` is above `max_stale`.
    fn is_old(&self, (known_leader, contact): (bool, i64)) -> bool {
        let max_stale = self.config.dns.max_stale;
        let contact = Duration::from_nanos(u64::try_from(contact).unwrap_or_default());
        // Without a leader since its start, a server does not know the age.
        let is_unknown = !known_leader && contact.is_zero();
        contact > max_stale || (is_unknown && max_stale < MAX_STALE)
    }
}

async fn decoded<T: DeserializeOwned>(reply: RawReply) -> Result<(T, Permit), String> {
    let permit = reply.permit().await;
    Ok((reply.decode(&permit)?, permit))
}

/// Whether a server says that there is no such prepared query (http-api.md §7.2).
fn is_no_query(e: &str) -> bool {
    e.trim_start_matches(FORWARDED) == "Query not found"
}

/// The nodes of a client agent.
struct Nodes {
    names: HashMap<IpAddr, Name>,
    read_at: Instant,
}

/// Whether an answer from `found` denies what was asked for.
fn is_missing(found: &Found) -> bool {
    match found {
        Found::Nothing => true,
        Found::Instances { nodes, .. } | Found::Servers(Some(nodes)) => nodes.is_empty(),
        _ => false,
    }
}

/// As `by_name` in `unsu-http`'s `routes/query.rs`.
fn execute(
    config: &Config,
    name: &str,
    client: SocketAddr,
    allow_stale: bool,
) -> PreparedQueryExecuteRequest {
    let datacenter = &config.datacenter;
    PreparedQueryExecuteRequest {
        datacenter: datacenter.clone(),
        agent: QuerySource {
            datacenter: datacenter.clone(),
            node: config.node_name.clone(),
            ..QuerySource::default()
        },
        source: QuerySource {
            datacenter: datacenter.clone(),
            // A socket on `::` names an IPv4 client by its mapped address.
            ip: client.ip().to_canonical().to_string(),
            ..QuerySource::default()
        },
        // The state finds it in any case (dns.md §28), but the `Regexp` of a template sees what is
        // sent, and some resolvers mix the case (ruling: M6-Q39).
        query_id_or_name: name.to_ascii_lowercase(),
        allow_stale,
        ..PreparedQueryExecuteRequest::default()
    }
}

/// The name of each address, for PTR (ruling: M6-Q14).
#[derive(Default)]
struct Names {
    /// The last that were read.
    known: std::sync::Mutex<Option<Arc<Known>>>,
    /// Held by the query that reads them.
    reading: tokio::sync::Mutex<()>,
    #[cfg(test)]
    reads: std::sync::atomic::AtomicUsize,
}

struct Known {
    names: HashMap<IpAddr, Name>,
    read_at: Instant,
    /// What they were read from.
    state: State,
    /// Whether the server had caught up by then (ruling: M8-Q9).
    caught_up: bool,
}

/// The restore mark, and the index of the nodes and services.
type State = (u64, u64);

fn state(s: &Snapshot) -> State {
    let index = s.table_index_for(&[Table::Nodes, Table::Services]);
    (s.restored_at(), index)
}

impl Names {
    /// The name of `ip`. One query reads the names again when that is due; the others are answered
    /// from those there are, and wait only if there are none yet. `caught_up` is that of the server.
    async fn find(
        &self,
        reader: &Reader,
        zone: &Zone,
        ip: IpAddr,
        caught_up: bool,
    ) -> Result<Option<Name>, String> {
        if reader.snapshot().index() == 0 {
            // unsu text
            return Err("the server has no state yet".into());
        }
        let name = |known: &Known| match known.names.get(&ip) {
            // unsu text
            None if !known.caught_up => {
                Err("the names are from before the server caught up".into())
            }
            name => Ok(name.cloned()),
        };
        let _reading = match self.known() {
            None => self.reading.lock().await,
            Some(known) if known.is_due(reader, caught_up) => match self.reading.try_lock() {
                Ok(reading) => reading,
                Err(_) => return name(&known),
            },
            Some(known) => return name(&known),
        };
        // Another query may have read them meanwhile.
        if let Some(known) = self.known().filter(|k| !k.is_due(reader, caught_up)) {
            return name(&known);
        }
        let permit = Permit::acquire(true).await;
        permit.run(|| {
            let known = Arc::new(Known::read(&reader.snapshot(), zone, caught_up));
            // Freeing the old ones takes long too, so not under the lock.
            let old = self.lock().replace(Arc::clone(&known));
            drop(old);
            #[cfg(test)]
            self.reads
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            name(&known)
        })
    }

    fn known(&self) -> Option<Arc<Known>> {
        self.lock().clone()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Option<Arc<Known>>> {
        self.known.lock().unwrap_or_else(PoisonError::into_inner)
    }

    #[cfg(test)]
    fn reads(&self) -> usize {
        self.reads.load(std::sync::atomic::Ordering::Relaxed)
    }
}

impl Known {
    fn is_due(&self, reader: &Reader, caught_up: bool) -> bool {
        let is_new = || self.caught_up != caught_up || self.state != state(&reader.snapshot());
        self.read_at.elapsed() >= NAMES_EVERY && is_new()
    }

    /// The first node with an address has it, else the first service. What has no name in DNS is left
    /// out (ruling: M6-Q36).
    fn read(s: &Snapshot, zone: &Zone, caught_up: bool) -> Self {
        let mut names = HashMap::new();
        let domain = &zone.domain.name;
        let nodes = s
            .nodes()
            .map(|n| (&n.address, zone.name(&n.node, "node", domain)));
        let services = s
            .instances()
            .map(|(_, i)| (&i.address, zone.name(&i.service, "service", domain)));
        for (address, name) in nodes.chain(services) {
            if let (Ok(ip), Some(name)) = (address.parse(), name) {
                names.entry(ip).or_insert(name);
            }
        }
        Self {
            names,
            read_at: Instant::now(),
            state: state(s),
            caught_up,
        }
    }
}

#[cfg(test)]
mod tests {
    use hickory_proto::op::{Message, Query};
    use serde_json::json;
    use tokio::time::advance;
    use unsu_state::{Restore, Store, write};
    use unsu_structs::{IndexEntry, Node, RegisterRequest};

    use super::*;
    use crate::common::{client, dns, on_server, register, support};

    /// Writes the node `n` with this address.
    fn move_to(store: &mut Store, index: u64, ip: IpAddr) {
        let mut w = write(store, index).unwrap();
        let node = Node {
            node: "n".into(),
            address: ip.to_string(),
            ..Node::default()
        };
        w.ensure_node(node).unwrap();
        w.commit();
    }

    fn zone() -> Zone {
        Zone::new("consul", "", "dc1").unwrap()
    }

    fn node_name(node: &str, zone: &Zone) -> Option<Name> {
        zone.name(node, "node", &zone.domain.name)
    }

    fn ip(i: u64) -> IpAddr {
        IpAddr::from(u32::try_from(i).unwrap().to_be_bytes())
    }

    // req: DNS-001, SEC-007
    #[tokio::test(start_paused = true)]
    async fn a_flood_reads_the_names_once_a_second() {
        // ruling: M6-Q14
        let zone = zone();
        let mut store = Store::new();
        let (names, reader) = (Names::default(), store.reader());
        assert!(names.find(&reader, &zone, ip(1), true).await.is_err());
        let start = Instant::now();
        for i in 1..=1000 {
            move_to(&mut store, i, ip(i));
            names.find(&reader, &zone, ip(i), true).await.unwrap();
            advance(Duration::from_millis(1)).await;
        }
        assert_eq!(start.elapsed(), Duration::from_secs(1));
        assert!(names.reads() <= 2, "{}", names.reads());
        // A second old at most, and then not read again without a change.
        for _ in 0..3 {
            let found = names.find(&reader, &zone, ip(1000), true).await.unwrap();
            assert_eq!(found, node_name("n", &zone));
            assert_eq!(names.find(&reader, &zone, ip(1), true).await.unwrap(), None);
            advance(NAMES_EVERY).await;
        }
        assert_eq!(names.reads(), 2);
        // Another state with the same index.
        let mut restore = Restore::new();
        let node = RegisterRequest {
            node: "m".into(),
            address: ip(2000).to_string(),
            ..RegisterRequest::default()
        };
        restore.register(node).unwrap();
        restore.index(IndexEntry {
            key: "nodes".into(),
            value: 1000,
        });
        let before = state(&reader.snapshot());
        restore.install(&mut store, 1000).unwrap();
        assert_eq!(state(&reader.snapshot()).1, before.1);
        let found = names.find(&reader, &zone, ip(2000), true).await.unwrap();
        assert_eq!(found, node_name("m", &zone));
    }

    // req: DNS-001, SEC-007
    #[tokio::test(start_paused = true)]
    async fn a_known_name_does_not_wait_for_the_next_read() {
        // ruling: M6-Q14
        const LONG: Duration = Duration::from_mins(1);
        let zone = zone();
        let mut store = Store::new();
        let (names, reader) = (Names::default(), store.reader());
        let find = |i| names.find(&reader, &zone, ip(i), true);
        move_to(&mut store, 1, ip(1));
        let mut held = Vec::new();
        for _ in 0..4 {
            held.push(Permit::acquire(true).await);
        }
        // Without any there is nothing to answer.
        let mut both = Box::pin(async { tokio::join!(find(1), find(1)) });
        assert!(timeout(LONG, &mut both).await.is_err());
        assert_eq!(names.reads(), 0);
        held.clear();
        // The second waited for the first, and finds what that read.
        let (a, b) = both.await;
        assert_eq!((a.unwrap(), names.reads()), (node_name("n", &zone), 1));
        assert!(b.unwrap().is_some());

        for _ in 0..4 {
            held.push(Permit::acquire(true).await);
        }
        move_to(&mut store, 2, ip(2));
        advance(NAMES_EVERY).await;
        let mut first = Box::pin(find(2));
        assert!(timeout(LONG, &mut first).await.is_err());
        let start = Instant::now();
        let second = timeout(LONG, find(1)).await.unwrap();
        assert!(second.unwrap().is_some());
        assert_eq!(find(2).await.unwrap(), None);
        assert_eq!(start.elapsed(), Duration::ZERO);
        held.clear();
        assert!(first.await.unwrap().is_some());
        assert_eq!(find(1).await.unwrap(), None);
        assert_eq!(names.reads(), 2);
    }

    // req: DNS-003, ARC-6
    #[test]
    fn a_large_reply_keeps_its_permit() {
        // ruling: M6-Q20
        on_server(async |server| {
            let text = "x".repeat(500);
            for i in 0..150 {
                let service = json!({"Service": "large", "Tags": ["t"], "Meta": {"m": text}});
                let node = format!("n{i}");
                let body = json!({"Node": node, "Address": "10.0.0.1", "Service": service});
                register(&server, body).await;
            }
            register(&server, json!({"Node": "one", "Address": "10.0.0.2"})).await;
            let dns = dns(&server, "");
            for (name, is_long) in [
                ("large.service.consul.", true),
                ("t.large.service.consul.", true),
                ("one.node.consul.", false),
            ] {
                let mut m = Message::query();
                m.add_query(Query::query(Name::from_ascii(name).unwrap(), RecordType::A));
                let Read::Asked(asked) = read(&m.to_vec().unwrap(), true) else {
                    panic!("{name}");
                };
                let (found, permit) = dns.0.now().find(&asked, client()).await;
                assert!(!matches!(found, Found::Nothing | Found::Failed), "{name}");
                assert_eq!(permit.is_long(), is_long, "{name}");
            }
        });
    }

    // req: DNS-001, PQ-001
    #[test]
    fn a_query_names_the_client_and_the_agent() {
        let dir = std::path::Path::new("/unused");
        let config = support::config(dir, "", "datacenter = \"dc7\"\nnode_name = \"n7\"\n");
        let of = |datacenter: &str| QuerySource {
            datacenter: datacenter.into(),
            ..QuerySource::default()
        };
        let want = PreparedQueryExecuteRequest {
            datacenter: "dc7".into(),
            agent: QuerySource {
                node: "n7".into(),
                ..of("dc7")
            },
            source: QuerySource {
                ip: "127.0.0.1".into(),
                ..of("dc7")
            },
            query_id_or_name: "a-query".into(),
            allow_stale: true,
            ..PreparedQueryExecuteRequest::default()
        };
        // On `::` a client with an IPv4 address has a mapped one.
        for client in ["127.0.0.1:40000", "[::ffff:127.0.0.1]:40000"] {
            let client = client.parse().unwrap();
            assert_eq!(execute(&config, "A-Query", client, true), want);
        }
    }
}
