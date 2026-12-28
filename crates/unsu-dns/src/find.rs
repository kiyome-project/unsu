//! Answers a packet with what the server knows. All goes through [`Server::call`], but for the names
//! of addresses (ruling: M6-Q3).

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use hickory_proto::rr::{Name, RecordType};
use kiyome_core::Env;
use kiyome_gotypes::duration::parse_go_signed;
use serde::de::DeserializeOwned;
use tokio::sync::Mutex;
use tokio::time::Instant;
use unsu_config::Config;
use unsu_rpc::{FORWARDED, Request};
use unsu_server::{Permit, Rare, Server};
use unsu_state::{Reader, Snapshot, Table, TableIndexFor as _};
use unsu_structs::{
    CheckServiceNode, IndexedCheckServiceNodes, IndexedNodeServices, NodeSpecificRequest,
    PreparedQueryExecuteRequest, PreparedQueryExecuteResponse, QuerySource, ServiceSpecificRequest,
};

use crate::answer::{Answering, Found, answer, node_name, seconds, service_name};
use crate::lookup::{BadDomain, Lookup, Zone, lookup};
use crate::packet::{Asked, Read, encode, read};

/// The default of `max_stale` (config.md §5.5).
const MAX_STALE: Duration = Duration::from_hours(87600);

/// How often the names of addresses are read again at most (ruling: M6-Q14).
const NAMES_EVERY: Duration = Duration::from_secs(1);

/// What a lookup found, with the permit of a large reply for the rest of the work on it (ruling:
/// M6-Q20); or the server's text.
type Looked = Result<(Found, Permit), String>;

/// Answers queries from a server. Clones share it.
#[derive(Clone)]
pub struct Dns(Arc<Inner>);

struct Inner {
    server: Server,
    config: Arc<Config>,
    zone: Zone,
    env: Env,
    names: Mutex<Names>,
    failed: Rare,
}

impl Dns {
    /// The DNS of `server`, which runs with `config`.
    ///
    /// # Errors
    /// A `domain` that DNS cannot serve (ruling: M6-Q26).
    pub fn new(server: Server, config: Arc<Config>, env: Env) -> Result<Self, BadDomain> {
        Ok(Self(Arc::new(Inner {
            server,
            zone: Zone::new(&config.domain, &config.datacenter)?,
            config,
            env,
            names: Mutex::default(),
            failed: Rare::default(),
        })))
    }

    /// The reply to `packet`, or none (ruling: M6-Q13).
    pub async fn answer(&self, packet: &[u8], client: SocketAddr, tcp: bool) -> Option<Vec<u8>> {
        let asked = match read(packet, tcp) {
            Read::Asked(asked) => asked,
            Read::Refuse(m) => return encode(&m, true).ok(),
            Read::Ignore => return None,
        };
        let (found, permit) = self.0.find(&asked, client).await;
        let (dns, env) = (&self.0.config.dns, &self.0.env);
        let with = Answering {
            dns,
            zone: &self.0.zone,
            serial: u32::try_from(env.clock().now().as_second()).unwrap_or_default(),
            rng: &**env.rng(),
        };
        permit.run(|| encode(&answer(&asked, found, &with), !dns.disable_compression).ok())
    }
}

impl Inner {
    async fn find(&self, asked: &Asked, client: SocketAddr) -> (Found, Permit) {
        let name = &asked.query.name;
        let of_servers = matches!(asked.query.query_type, RecordType::SOA | RecordType::NS)
            && self.zone.domain.zone_of(name);
        let looked = if of_servers {
            // ruling: M6-Q18
            let servers = self.service("consul", false, client).await;
            servers.map(|(nodes, permit)| (Found::Servers(Some(nodes)), permit))
        } else {
            self.look_up(lookup(name, &self.zone), client).await
        };
        looked.unwrap_or_else(|problem| {
            // ruling: M6-Q10. unsu text; the reason can hold the name asked.
            if let Some(left_out) = self.failed.due() {
                tracing::warn!(
                    left_out,
                    "a DNS lookup failed; the reason is logged at debug"
                );
            }
            tracing::debug!("a DNS lookup failed: {problem}");
            let found = if of_servers {
                Found::Servers(None)
            } else {
                Found::Failed
            };
            (found, Permit::default())
        })
    }

    async fn look_up(&self, lookup: Lookup, client: SocketAddr) -> Looked {
        let found = match lookup {
            Lookup::Node(name) => return self.node(&name, client).await,
            Lookup::Service { name, tag } => {
                let only_passing = self.config.dns.only_passing;
                let (mut nodes, permit) = self.service(&name, only_passing, client).await?;
                if let Some(tag) = tag {
                    // ruling: M6-Q8
                    nodes.retain(|n| {
                        let tags = n.service.iter().flat_map(|s| s.tags.iter().flatten());
                        tags.into_iter().any(|t| t.eq_ignore_ascii_case(&tag))
                    });
                }
                let found = Found::Instances {
                    service: name,
                    ttl: None,
                    nodes,
                };
                return Ok((found, permit));
            }
            Lookup::Query(name) => return self.query(&name, client).await,
            Lookup::Reverse(ip) => self.reverse(ip).await?,
            Lookup::Address(ip) => Found::Address(ip),
            Lookup::Virtual => Found::Empty,
            Lookup::Unknown => Found::Nothing,
            Lookup::Outside => Found::Outside,
        };
        Ok((found, Permit::default()))
    }

    async fn node(&self, name: &str, client: SocketAddr) -> Looked {
        let request = |allow_stale| {
            Request::CatalogNodeServices(Box::new(NodeSpecificRequest {
                datacenter: self.config.datacenter.clone(),
                node: name.to_owned(),
                allow_stale,
                ..NodeSpecificRequest::default()
            }))
        };
        let age = |r: &IndexedNodeServices| (r.known_leader, r.last_contact);
        let (reply, permit) = self.read(client, request, age).await?;
        let node = reply.node_services.and_then(|n| n.node);
        Ok((node.map_or(Found::Nothing, Found::Node), permit))
    }

    /// The instances of a service that are not critical, or that pass all their checks.
    async fn service(
        &self,
        name: &str,
        only_passing: bool,
        client: SocketAddr,
    ) -> Result<(Vec<CheckServiceNode>, Permit), String> {
        let request = |allow_stale| {
            Request::HealthServiceNodes(Box::new(ServiceSpecificRequest {
                datacenter: self.config.datacenter.clone(),
                service_name: name.to_owned(),
                // ruling: M4c-Q127
                health_filter_type: if only_passing { 2 } else { 1 },
                allow_stale,
                ..ServiceSpecificRequest::default()
            }))
        };
        let age = |r: &IndexedCheckServiceNodes| (r.known_leader, r.last_contact);
        let (reply, permit) = self.read(client, request, age).await?;
        Ok((reply.nodes.unwrap_or_default(), permit))
    }

    async fn query(&self, name: &str, client: SocketAddr) -> Looked {
        let datacenter = &self.config.datacenter;
        // As `by_name` in `unsu-http`'s `routes/query.rs`.
        let request = |allow_stale| {
            Request::PreparedQueryExecute(Box::new(PreparedQueryExecuteRequest {
                datacenter: datacenter.clone(),
                agent: QuerySource {
                    datacenter: datacenter.clone(),
                    node: self.config.node_name.clone(),
                    ..QuerySource::default()
                },
                source: QuerySource {
                    datacenter: datacenter.clone(),
                    ip: client.ip().to_string(),
                    ..QuerySource::default()
                },
                // The server takes a query's name as it is, and `WEB-PQ` finds `web-pq` (dns.md
                // §10). shortcut: DNS does not find a query with a capital in its name; when one
                // is needed, let the server resolve names without case.
                query_id_or_name: name.to_ascii_lowercase(),
                allow_stale,
                ..PreparedQueryExecuteRequest::default()
            }))
        };
        let age = |r: &PreparedQueryExecuteResponse| (r.known_leader, r.last_contact);
        let (reply, permit) = match self.read(client, request, age).await {
            // http-api.md §7.2; ruling: M6-Q10
            Err(e) if e.strip_prefix(FORWARDED).unwrap_or(&e) == "Query not found" => {
                return Ok((Found::Nothing, Permit::default()));
            }
            reply => reply?,
        };
        let ttl = parse_go_signed(&reply.dns.ttl).ok();
        let ttl = ttl.and_then(|nanos| u64::try_from(nanos).ok());
        let found = Found::Instances {
            service: reply.service,
            ttl: ttl.map(|nanos| seconds(Duration::from_nanos(nanos))),
            nodes: reply.nodes.unwrap_or_default(),
        };
        Ok((found, permit))
    }

    async fn reverse(&self, ip: IpAddr) -> Result<Found, String> {
        let mut names = self.names.lock().await;
        let name = names.find(&self.server.reader(), &self.zone, ip).await?;
        Ok(name.map_or(Found::Nothing, Found::Name))
    }

    /// The reply to `request`, which gets `AllowStale`; `age` gives its `KnownLeader` and
    /// `LastContact`. One that is too old is read again from the leader (ruling: M6-Q9).
    async fn read<T: DeserializeOwned>(
        &self,
        client: SocketAddr,
        request: impl Fn(bool) -> Request,
        age: impl Fn(&T) -> (bool, i64),
    ) -> Result<(T, Permit), String> {
        let dns = &self.config.dns;
        let (reply, permit) = self.ask(client, request(dns.allow_stale)).await?;
        let (known_leader, contact) = age(&reply);
        let contact = Duration::from_nanos(u64::try_from(contact).unwrap_or_default());
        // Without a leader since its start, a server does not know the age.
        let is_unknown = !known_leader && contact.is_zero();
        let is_old = contact > dns.max_stale || (is_unknown && dns.max_stale < MAX_STALE);
        if !(dns.allow_stale && is_old) {
            return Ok((reply, permit));
        }
        // Whoever has a permit waits for nothing.
        drop((reply, permit));
        self.ask(client, request(false)).await
    }

    async fn ask<T: DeserializeOwned>(
        &self,
        client: SocketAddr,
        request: Request,
    ) -> Result<(T, Permit), String> {
        let reply = self.server.call(request, client).await?;
        let permit = reply.permit().await;
        Ok((reply.decode(&permit)?, permit))
    }
}

/// The name of each address, for PTR (ruling: M6-Q14).
#[derive(Default)]
struct Names {
    of: HashMap<IpAddr, Name>,
    /// When they were read, and which state.
    read: Option<(Instant, State)>,
    #[cfg(test)]
    reads: usize,
}

/// The restore mark, and the index of the nodes and services.
type State = (u64, u64);

fn state(s: &Snapshot) -> State {
    let index = s.table_index_for(&[Table::Nodes, Table::Services]);
    (s.restored_at(), index)
}

impl Names {
    async fn find(
        &mut self,
        reader: &Reader,
        zone: &Zone,
        ip: IpAddr,
    ) -> Result<Option<Name>, String> {
        let now = reader.snapshot();
        if now.index() == 0 {
            // unsu text
            return Err("the server has no state yet".into());
        }
        let is_due =
            |(at, of): &(Instant, State)| *of != state(&now) && at.elapsed() >= NAMES_EVERY;
        let is_due = self.read.as_ref().is_none_or(is_due);
        // Not kept while the permit is waited for.
        drop(now);
        if is_due {
            let permit = Permit::acquire(true).await;
            permit.run(|| self.read(&reader.snapshot(), zone));
        }
        Ok(self.of.get(&ip).cloned())
    }

    /// The first node with an address has it, else the first service. What has no name in DNS is left
    /// out (ruling: M6-Q15).
    fn read(&mut self, s: &Snapshot, zone: &Zone) {
        self.of.clear();
        let nodes = s.nodes().map(|n| (&n.address, node_name(&n.node, zone)));
        let services = s
            .instances()
            .map(|(_, i)| (&i.address, service_name(&i.service, zone)));
        for (address, name) in nodes.chain(services) {
            if let (Ok(ip), Some(name)) = (address.parse(), name) {
                self.of.entry(ip).or_insert(name);
            }
        }
        self.read = Some((Instant::now(), state(s)));
        #[cfg(test)]
        {
            self.reads += 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use unsu_state::{Store, write};
    use unsu_structs::Node;

    use super::*;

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

    // req: DNS-001, SEC-007
    #[tokio::test(start_paused = true)]
    async fn a_flood_reads_the_names_once_a_second() {
        // ruling: M6-Q14
        let zone = Zone::new("consul", "dc1").unwrap();
        let mut store = Store::new();
        let (mut names, reader) = (Names::default(), store.reader());
        let ip = |i: u64| IpAddr::from(u32::try_from(i).unwrap().to_be_bytes());
        assert!(names.find(&reader, &zone, ip(1)).await.is_err());
        let start = Instant::now();
        for i in 1..=1000 {
            move_to(&mut store, i, ip(i));
            names.find(&reader, &zone, ip(i)).await.unwrap();
            tokio::time::advance(Duration::from_millis(1)).await;
        }
        assert_eq!(start.elapsed(), Duration::from_secs(1));
        assert!(names.reads <= 2, "{}", names.reads);
        // A second old at most, and then not read again without a change.
        for _ in 0..3 {
            let found = names.find(&reader, &zone, ip(1000)).await.unwrap();
            assert_eq!(found, node_name("n", &zone));
            assert_eq!(names.find(&reader, &zone, ip(1)).await.unwrap(), None);
            tokio::time::advance(NAMES_EVERY).await;
        }
        assert_eq!(names.reads, 2);
    }
}
