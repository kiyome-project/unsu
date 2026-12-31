//! What was found to a message. Pure: no clock, no I/O, and randomness only from the caller.

use std::collections::HashSet;
use std::net::IpAddr;
use std::time::Duration;

use hickory_proto::op::{Message, OpCode, ResponseCode};
use hickory_proto::rr::rdata::{CNAME, NS, PTR, SOA, SRV, TXT};
use hickory_proto::rr::{Name, RData, Record, RecordType};
use kiyome_core::{Rng, rng::shuffle};
use unsu_config::Dns;
use unsu_state::fold;
use unsu_structs::{CheckServiceNode, HealthCheck, Node, NodeService};

use crate::lookup::{Domain, Zone, dns_name};
use crate::packet::{Asked, Sections, opt, write};

/// What a lookup found.
#[derive(Debug)]
pub(crate) enum Found {
    Node(Box<Node>),
    /// The instances to answer with; none is NXDOMAIN. `ttl` is the query's own, and `ordered`
    /// whether they come in the order that they have (dns.md §27), else in any.
    Instances {
        service: String,
        ttl: Option<u32>,
        ordered: bool,
        nodes: Vec<CheckServiceNode>,
    },
    Address(IpAddr),
    /// The name a PTR points to.
    Name(Name),
    /// The servers, for NS and SOA; `None` when they could not be read.
    Servers(Option<Vec<CheckServiceNode>>),
    /// The name is there, without data of any type.
    Empty,
    /// The name is not there.
    Nothing,
    /// Not a name of this server.
    Outside,
    /// A zone transfer was asked for.
    Transfer,
    /// The lookup failed.
    Failed,
}

/// What an answer is built with.
#[derive(Debug)]
pub(crate) struct Answering<'a> {
    pub dns: &'a Dns,
    pub zone: &'a Zone,
    /// Of the SOA.
    pub serial: u32,
    pub rng: &'a dyn Rng,
}

/// The reply to `asked`.
pub(crate) fn answer(asked: &Asked, found: Found, with: &Answering<'_>) -> Message {
    let kind = asked.query.query_type;
    let found = match found {
        // dns.md §15: a SOA does without the set. ruling: M6-Q33: a NS does not.
        Found::Servers(None) if kind != RecordType::SOA => Found::Failed,
        found => found,
    };
    let mut m = Message::response(asked.id, OpCode::Query);
    m.metadata.recursion_desired = asked.rd;
    m.metadata.checking_disabled = asked.cd;
    // dns.md §13.2, §14, §15
    let is_ours = !matches!(found, Found::Outside);
    m.metadata.authoritative = is_ours;
    m.queries.push(asked.query.clone());
    m.edns = asked.edns.filter(|_| is_ours).map(|_| opt());
    let name = &asked.query.name;
    // Under a reverse zone nothing has a domain but its SOA and the PTR.
    let domain = with.zone.of(name).unwrap_or(&with.zone.domain);
    let mut reply = Reply {
        message: m,
        domain,
        domain_asked: name.trim_to(usize::from(domain.name.num_labels())),
        pairs: vec![],
        texts: vec![],
        beside_soa: false,
        owner: name,
        kind,
        with,
    };
    // dns.md §24: all that a SOA query for the name of an address gives, there or not.
    if kind == RecordType::SOA && matches!(found, Found::Name(_) | Found::Nothing) {
        let soa = reply.soa(&with.zone.domain);
        reply.message.authorities.push(soa);
    }
    let mut most = usize::MAX;
    match found {
        Found::Node(node) => reply.node(&node),
        Found::Instances { nodes, .. } if nodes.is_empty() => {
            reply.negative(ResponseCode::NXDomain);
        }
        Found::Instances {
            service,
            ttl,
            ordered,
            nodes,
        } => {
            // dns.md §13.4; a limit of 0 is none.
            let limit = usize::try_from(with.dns.a_record_limit).unwrap_or_default();
            if kind != RecordType::SRV && limit > 0 {
                most = limit;
            }
            let ttl = ttl.map_or_else(|| service_ttl(with.dns, &service), held);
            reply.instances(&nodes, ttl, ordered);
        }
        Found::Address(ip) => {
            let ttl = seconds(with.dns.node_ttl);
            let mut record = address_record(reply.owner, ttl, ip);
            // dns.md §21: these two labels are always in lower case.
            let rest = name.iter().skip(2);
            let hex = hex(ip);
            let labels = [hex.as_bytes(), b"addr"].into_iter().chain(rest);
            record.name = Name::from_labels(labels).unwrap_or(record.name);
            if is_of(ip, kind) {
                reply.add(record, None);
            } else {
                reply.message.additionals.push(record);
            }
        }
        // dns.md §20: whatever the TTLs are, 0.
        Found::Name(name) => {
            let record = Record::from_rdata(reply.owner.clone(), 0, RData::PTR(PTR(name)));
            reply.add(record, None);
        }
        Found::Servers(nodes) => reply.servers(&nodes.unwrap_or_default()),
        Found::Empty => {}
        Found::Nothing => reply.negative(ResponseCode::NXDomain),
        Found::Outside => reply.message.metadata.response_code = ResponseCode::Refused,
        // dns.md §14
        Found::Transfer => reply.message.metadata.response_code = ResponseCode::NotImp,
        Found::Failed => reply.message.metadata.response_code = ResponseCode::ServFail,
    }
    reply.cut(asked, most)
}

/// An answer, and the address of the name it points to.
type Pair = (Record, Option<Record>);

/// A reply that is being built.
struct Reply<'a> {
    /// Without the records of `pairs` and `texts`.
    message: Message,
    /// The answers, or the servers beside the SOA.
    pairs: Vec<Pair>,
    /// The metadata in the additional section.
    texts: Vec<Record>,
    /// Whether the pairs belong in the authority section, beside the SOA that is the answer.
    beside_soa: bool,
    /// The name asked, which owns the answers.
    owner: &'a Name,
    /// The domain it is in.
    domain: &'a Domain,
    /// The same as the client wrote it.
    domain_asked: Name,
    kind: RecordType,
    with: &'a Answering<'a>,
}

/// The most answers without EDNS, whatever `udp_answer_limit` says (dns.md §13.1).
const MOST_SMALL: usize = 8;
/// The most servers beside a SOA and in an answer to NS (dns.md §25).
const MOST_SERVERS: usize = 3;
/// No answer takes less: a pointer to its name, type, class, TTL, length and one byte.
const LEAST_BYTES: usize = 13;

impl Reply<'_> {
    fn add(&mut self, answer: Record, address: Option<Record>) {
        self.pairs.push((answer, address));
    }

    /// The message with as many answers as the client takes, `most` of them at most, whatever its
    /// transport (dns.md §13).
    fn cut(mut self, asked: &Asked, mut most: usize) -> Message {
        let dns = self.with.dns;
        let (answers, room) = (self.pairs.len(), asked.room());
        // dns.md §29: only what is cut from these sets TC (ruling: M6-Q40).
        let left = answers.min(most);
        if asked.is_small() {
            // ruling: M6-Q31: 0 is no limit of its own.
            let limit = usize::try_from(dns.udp_answer_limit).unwrap_or_default();
            most = most.min(if limit == 0 {
                MOST_SMALL
            } else {
                limit.min(MOST_SMALL)
            });
        }
        let counted = answers > most;
        let compress = !dns.disable_compression;
        if counted || !self.fits(answers, compress, room) {
            // ruling: M6-Q30: also beside an answer that is alone, where Consul leaves it.
            self.texts.clear();
            let mut seen = HashSet::new();
            for (_, address) in &mut self.pairs {
                address.take_if(|a| !seen.insert((a.name.clone(), a.data.clone())));
            }
            // The names count in full once there were more answers than the limit.
            let measured = compress && !(counted && asked.is_small());
            // An answer that is alone is never dropped. `over` does not fit; a search takes few
            // looks, however many answers there are.
            let mut fits = usize::from(!self.beside_soa).min(answers);
            let mut over = most.min(answers).min(room / LEAST_BYTES) + 1;
            while over - fits > 1 {
                let half = fits.midpoint(over);
                if self.fits(half, measured, room) {
                    fits = half;
                } else {
                    over = half;
                }
            }
            let cut = fits < left && !self.beside_soa;
            self.message.metadata.truncation = cut && dns.enable_truncate;
            if !self.fits(fits, compress, asked.room_of_one()) {
                // ruling: M6-Q30: larger than any may be, so the client has to ask over TCP.
                fits = 0;
                self.message.metadata.truncation = true;
            }
            if !self.fits(fits, compress, room) {
                // ruling: M6-Q39, as RFC 2181 §9: a SOA or an address that belongs to no answer goes
                // without TC.
                self.message.authorities.clear();
                self.message.additionals.clear();
            }
            self.pairs.truncate(fits);
        }
        let (records, addresses): (Vec<_>, Vec<_>) = self.pairs.into_iter().unzip();
        let mut m = self.message;
        let section = if self.beside_soa {
            &mut m.authorities
        } else {
            &mut m.answers
        };
        section.extend(records);
        m.additionals.extend(addresses.into_iter().flatten());
        m.additionals.extend(self.texts);
        m
    }

    /// Whether the message has at most `room` bytes with the first `count` pairs.
    fn fits(&self, count: usize, compress: bool, room: usize) -> bool {
        let m = &self.message;
        let pairs = self.pairs.get(..count).unwrap_or_default();
        #[cfg(test)]
        tests::SIZED.with(|n| n.set(n.get() + pairs.len()));
        let mut sections = [&m.answers, &m.authorities, &m.additionals].map(|s| s.iter().collect());
        let [answers, authorities, additionals]: &mut Sections<'_> = &mut sections;
        let section = if self.beside_soa {
            authorities
        } else {
            answers
        };
        section.extend(pairs.iter().map(|(record, _)| record));
        additionals.extend(pairs.iter().filter_map(|(_, address)| address.as_ref()));
        additionals.extend(&self.texts);
        write(m, &sections, compress, room).is_some()
    }

    /// The code and the SOA (dns.md §6).
    fn negative(&mut self, code: ResponseCode) {
        self.message.metadata.response_code = code;
        // dns.md §18: that of `alt_domain` only for a query that has it in lower case.
        let domain = if self.domain.name.eq_case(&self.domain_asked) {
            self.domain
        } else {
            &self.with.zone.domain
        };
        let soa = self.soa(domain);
        self.message.authorities.push(soa);
    }

    /// dns.md §5
    fn soa(&self, domain: &Domain) -> Record {
        let soa = self.with.dns.soa;
        let ttl = held(soa.min_ttl);
        // Intervals are signed on the wire and in hickory-proto.
        let signed = |n: u32| i32::try_from(n).unwrap_or(i32::MAX);
        let data = SOA::new(
            domain.mname.clone(),
            domain.rname.clone(),
            self.with.serial,
            signed(soa.refresh),
            signed(soa.retry),
            signed(soa.expire),
            ttl,
        );
        Record::from_rdata(domain.name.clone(), ttl, RData::SOA(data))
    }

    /// A node by its name (dns.md §4, §5, §22).
    fn node(&mut self, node: &Node) {
        let ttl = seconds(self.with.dns.node_ttl);
        let address = Address::of(node, self.kind);
        let hosted = matches!(address, Some(Address::Host(_)));
        let record = match address {
            Some(Address::Ip(ip)) if is_of(ip, self.kind) => {
                Some(address_record(self.owner, ttl, ip))
            }
            Some(Address::Host(host)) if by_address(self.kind) => {
                Some(host_record(self.owner, ttl, host))
            }
            _ => None,
        };
        if let Some(record) = record {
            self.add(record, None);
        }
        let dns = self.with.dns;
        match self.kind {
            RecordType::A | RecordType::AAAA if dns.node_meta_txt => {
                self.texts = self.metadata(self.owner, ttl, node);
            }
            RecordType::ANY if hosted => {}
            RecordType::TXT | RecordType::ANY => {
                for text in self.metadata(self.owner, ttl, node) {
                    self.add(text, None);
                }
            }
            _ => {}
        }
    }

    /// The metadata of a node, shuffled (dns.md §8).
    fn metadata(&self, owner: &Name, ttl: u32, node: &Node) -> Vec<Record> {
        let text = |(key, value): (&String, &String)| {
            let text = format!("{key}={value}");
            // One of 64 KiB is left out: no message could carry it.
            let data = TXT::try_new(text.as_bytes().chunks(255)).ok()?;
            Some(Record::from_rdata(owner.clone(), ttl, RData::TXT(data)))
        };
        let mut texts: Vec<_> = node.meta.iter().flatten().filter_map(text).collect();
        shuffle(self.with.rng, &mut texts);
        texts
    }

    /// The instances of a service or a query (dns.md §4, §5).
    fn instances(&mut self, nodes: &[CheckServiceNode], ttl: u32, ordered: bool) {
        let mut nodes: Vec<_> = nodes.iter().filter_map(Instance::new).collect();
        if !ordered {
            shuffle(self.with.rng, &mut nodes);
        }
        match self.kind {
            RecordType::SRV => self.srv(&nodes, ttl),
            // dns.md §5: TXT is answered as A.
            RecordType::TXT => self.addresses(&nodes, ttl, RecordType::A),
            kind if by_address(kind) || kind == RecordType::CNAME => {
                self.addresses(&nodes, ttl, kind);
            }
            _ => {}
        }
        if self.pairs.is_empty() {
            self.negative(ResponseCode::NoError);
        }
    }

    /// Each address once; a host name only if there is no address of the type (dns.md §22).
    fn addresses(&mut self, nodes: &[Instance<'_>], ttl: u32, kind: RecordType) {
        let mut seen = HashSet::new();
        let mut host = None;
        for instance in nodes {
            match instance.address(kind) {
                Some(Address::Ip(ip)) if is_of(ip, kind) && seen.insert(ip) => {
                    self.add(address_record(self.owner, ttl, ip), None);
                }
                Some(Address::Host(name)) => host = host.or(Some(name)),
                _ => {}
            }
        }
        if let Some(host) = host.filter(|_| seen.is_empty()) {
            self.add(host_record(self.owner, ttl, host), None);
        }
    }

    fn srv(&mut self, nodes: &[Instance<'_>], ttl: u32) {
        let mut seen = HashSet::new();
        for instance in nodes {
            // dns.md §22: only an instance beside another on its node and port is the same. ruling:
            // M6-Q39: and only with the same address.
            let service = instance.service;
            if !seen.insert((&instance.node.node, service.port, &service.address)) {
                continue;
            }
            let Some((target, ip)) = instance.target(self.with.zone, &self.domain_asked) else {
                continue;
            };
            // dns.md §23: the port has the low 16 bits. §4: the priority is 1.
            let port = u16::try_from(service.port & 0xffff).unwrap_or_default();
            let data = RData::SRV(SRV::new(1, instance.weight(), port, target.clone()));
            let node = self
                .with
                .zone
                .name(&instance.node.node, "node", &self.domain_asked);
            // They have the name of the node, also when the target is `<hex>.addr` (dns.md §4).
            if let Some(node) = node.filter(|_| ip.is_some() && self.with.dns.node_meta_txt) {
                let texts = self.metadata(&node, ttl, instance.node);
                self.texts.extend(texts);
            }
            let address = ip.map(|ip| address_record(&target, ttl, ip));
            self.add(Record::from_rdata(self.owner.clone(), ttl, data), address);
        }
    }

    /// The SOA with the set of servers beside it, or the set (dns.md §5, §25).
    fn servers(&mut self, nodes: &[CheckServiceNode]) {
        let ttl = seconds(self.with.dns.node_ttl);
        if self.kind == RecordType::SOA {
            // dns.md §18
            let soa = self.soa(&self.with.zone.domain);
            self.message.answers.push(soa);
            self.beside_soa = true;
        }
        let mut nodes: Vec<_> = nodes.iter().filter_map(|n| n.node.as_deref()).collect();
        shuffle(self.with.rng, &mut nodes);
        let mut seen = HashSet::new();
        for node in nodes {
            if self.pairs.len() == MOST_SERVERS {
                break;
            }
            let name = Some(&node.node).filter(|n| !n.contains(['.', '_']));
            let name = name.and_then(|n| self.with.zone.name(n, "node", &self.domain.name));
            let Some(name) = name.filter(|n| seen.insert(n.clone())) else {
                continue;
            };
            let glue = match Address::of(node, RecordType::ANY) {
                Some(Address::Ip(ip)) => Some(address_record(&name, ttl, ip)),
                _ => None,
            };
            let record = Record::from_rdata(self.domain_asked.clone(), ttl, RData::NS(NS(name)));
            self.add(record, glue);
        }
    }
}

/// An instance of a service, and the node it runs on.
struct Instance<'a> {
    node: &'a Node,
    service: &'a NodeService,
    checks: &'a [HealthCheck],
}

impl<'a> Instance<'a> {
    fn new(of: &'a CheckServiceNode) -> Option<Self> {
        Some(Self {
            node: of.node.as_deref()?,
            service: of.service.as_deref()?,
            checks: of.checks.as_deref().unwrap_or_default(),
        })
    }

    /// Of the service, else of the node (dns.md §4).
    fn address(&self, kind: RecordType) -> Option<Address> {
        let own = &self.service.address;
        if own.is_empty() {
            Address::of(self.node, kind)
        } else {
            Address::parse(own)
        }
    }

    /// Where its SRV points to, and the address of that name: `<hex>.addr` for another address than
    /// that of the node, and a host name for itself (dns.md §4, §22). So is it for a node that DNS
    /// cannot name (ruling: M6-Q36).
    fn target(&self, zone: &Zone, domain: &Name) -> Option<(Name, Option<IpAddr>)> {
        match self.address(RecordType::SRV)? {
            Address::Host(host) => Some((host, None)),
            Address::Ip(ip) => {
                let of_node = Address::parse(&self.node.address) == Some(Address::Ip(ip));
                let node = of_node.then(|| zone.name(&self.node.node, "node", domain));
                let addr = || zone.name(&hex(ip), "addr", domain);
                Some((node.flatten().or_else(addr)?, Some(ip)))
            }
        }
    }

    /// dns.md §23
    fn weight(&self) -> u16 {
        let Some(weights) = &self.service.weights else {
            return 1;
        };
        let weight = if self.checks.iter().any(|c| c.status == "warning") {
            u16::try_from(weights.warning).ok()
        } else {
            u16::try_from(weights.passing).ok().filter(|w| *w > 0)
        };
        weight.unwrap_or(1)
    }
}

/// The address of a node or a service.
#[derive(Debug, PartialEq)]
enum Address {
    Ip(IpAddr),
    Host(Name),
}

impl Address {
    /// Of a node, for a query of this type: that of the LAN goes first, IPv6 before IPv4 where both
    /// would do (dns.md §22). ruling: M6-Q36: also `lan_ipv4` alone, which was not recorded.
    fn of(node: &Node, kind: RecordType) -> Option<Self> {
        let tagged = |key| {
            let address = node.tagged_addresses.as_ref()?.get(key)?;
            Some(Self::Ip(address.parse::<IpAddr>().ok()?.to_canonical()))
        };
        let v6 = || tagged("lan_ipv6").filter(|_| kind != RecordType::A);
        let v4 = || tagged("lan_ipv4").filter(|_| kind != RecordType::AAAA);
        v6().or_else(v4).or_else(|| Self::parse(&node.address))
    }

    /// `None` for one that is neither (ruling: M6-Q36).
    fn parse(s: &str) -> Option<Self> {
        if let Ok(ip) = s.parse::<IpAddr>() {
            // dns.md §22: an IPv4 address in an IPv6 one is IPv4.
            return Some(Self::Ip(ip.to_canonical()));
        }
        // RFC 1123 §2.1: the last label of a host name is no number.
        let named = |n: &Name| {
            let last = n.iter().next_back();
            last.is_some_and(|l| !l.iter().all(u8::is_ascii_digit))
        };
        dns_name(s).filter(named).map(Self::Host)
    }
}

/// Whether hosts are what this type asks for.
fn by_address(kind: RecordType) -> bool {
    matches!(kind, RecordType::A | RecordType::AAAA | RecordType::ANY)
}

/// Whether the record of `ip` is of this type.
fn is_of(ip: IpAddr, kind: RecordType) -> bool {
    kind == RecordType::ANY
        || kind
            == match ip {
                IpAddr::V4(_) => RecordType::A,
                IpAddr::V6(_) => RecordType::AAAA,
            }
}

fn address_record(owner: &Name, ttl: u32, ip: IpAddr) -> Record {
    Record::from_rdata(owner.clone(), ttl, RData::from(ip))
}

fn host_record(owner: &Name, ttl: u32, host: Name) -> Record {
    Record::from_rdata(owner.clone(), ttl, RData::CNAME(CNAME(host)))
}

/// Of the service, else of the longest prefix of its name, else 0 (dns.md §20; ruling: M6-Q35 for
/// the case).
fn service_ttl(dns: &Dns, service: &str) -> u32 {
    let (ttls, service) = (&dns.service_ttl, fold(service));
    let is_prefix = |key: &str| {
        key.strip_suffix('*')
            .is_some_and(|k| service.starts_with(k))
    };
    let prefixes = || ttls.iter().filter(|(key, _)| is_prefix(key));
    let longest = || prefixes().max_by_key(|(key, _)| key.len());
    let ttl = ttls
        .get(&*service)
        .or_else(|| longest().map(|(_, ttl)| ttl));
    ttl.copied().map_or(0, seconds)
}

/// Whole seconds.
pub(crate) fn seconds(ttl: Duration) -> u32 {
    held(u32::try_from(ttl.as_secs()).unwrap_or(u32::MAX))
}

/// At most the largest TTL: a larger one is read as 0 (RFC 2181 §8).
fn held(ttl: u32) -> u32 {
    ttl.min(i32::MAX.unsigned_abs())
}

/// The label of an address (dns.md §4).
fn hex(ip: IpAddr) -> String {
    match ip {
        IpAddr::V4(ip) => format!("{:08x}", u32::from(ip)),
        IpAddr::V6(ip) => format!("{:032x}", u128::from(ip)),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::cell::Cell;
    use std::collections::BTreeMap;
    use std::time::Duration;

    use hickory_proto::op::Query;
    use kiyome_testkit::SeededRng;
    use unsu_config::{RecursorStrategy, Soa};
    use unsu_structs::Weights;

    use super::*;
    use crate::packet::{Read, encode, read};
    use crate::recording::{canon, load, load_m6};

    thread_local! {
        /// How many answers [`Reply::fits`] looked at.
        pub(super) static SIZED: Cell<usize> = const { Cell::new(0) };
    }

    /// The defaults (config.md §5.5).
    pub(crate) fn dns() -> Dns {
        Dns {
            allow_stale: true,
            max_stale: Duration::from_hours(87600),
            node_ttl: Duration::ZERO,
            service_ttl: BTreeMap::new(),
            enable_truncate: false,
            only_passing: false,
            disable_compression: false,
            udp_answer_limit: 3,
            a_record_limit: 0,
            node_meta_txt: true,
            soa: Soa {
                expire: 86400,
                refresh: 3600,
                retry: 600,
                min_ttl: 0,
            },
            recursors: Vec::new(),
            recursor_strategy: RecursorStrategy::Sequential,
            recursor_timeout: Duration::from_secs(2),
            use_cache: false,
            cache_max_age: Duration::ZERO,
        }
    }

    /// `fixtures/dns/variants/ttl.hcl`
    fn ttl() -> Dns {
        let secs = Duration::from_secs;
        Dns {
            node_ttl: secs(5),
            service_ttl: BTreeMap::from([("*".into(), secs(10)), ("web".into(), secs(20))]),
            node_meta_txt: false,
            soa: Soa {
                expire: 333,
                refresh: 111,
                retry: 222,
                min_ttl: 30,
            },
            ..dns()
        }
    }

    fn name(s: &str) -> Name {
        Name::from_ascii(format!("{s}.")).unwrap()
    }

    /// A query over UDP without EDNS.
    fn ask(asked: &str, kind: RecordType) -> Asked {
        Asked {
            id: 0x1234,
            rd: true,
            cd: false,
            query: Query::query(name(asked), kind),
            edns: None,
            dnssec_ok: false,
            tcp: false,
        }
    }

    fn over_tcp(asked: Asked) -> Asked {
        Asked { tcp: true, ..asked }
    }

    fn zone() -> Zone {
        Zone::new("consul", "", "unsu-ref").unwrap()
    }

    /// The answer as the client reads it. It fits, whatever it is.
    fn reply_with(asked: &Asked, found: Found, dns: &Dns, rng: &dyn Rng) -> Message {
        let zone = zone();
        let with = Answering {
            dns,
            zone: &zone,
            serial: 7,
            rng,
        };
        let m = answer(asked, found, &with);
        let most = if m.answers.len() > 1 {
            asked.room()
        } else {
            asked.room_of_one()
        };
        assert!(encode(&m, true).unwrap().len() <= most);
        let sent = Message::from_vec(&encode(&m, true).unwrap()).unwrap();
        assert_eq!(canon(&sent), canon(&m));
        sent
    }

    fn reply(asked: &Asked, found: Found, dns: &Dns) -> Message {
        reply_with(asked, found, dns, &SeededRng::new(1))
    }

    fn node(name: &str, address: &str) -> Node {
        Node {
            node: name.into(),
            address: address.into(),
            ..Node::default()
        }
    }

    fn with_meta(name: &str, address: &str, meta: &[(&str, &str)]) -> Node {
        let pair = |(k, v): &(&str, &str)| ((*k).to_owned(), (*v).to_owned());
        Node {
            meta: Some(meta.iter().map(pair).collect()),
            ..node(name, address)
        }
    }

    /// An instance on `node`; the service has an address of its own unless it is empty.
    fn on(node: Node, address: &str, port: i64) -> CheckServiceNode {
        CheckServiceNode {
            node: Some(Box::new(node)),
            service: Some(Box::new(NodeService {
                address: address.into(),
                port,
                ..NodeService::default()
            })),
            checks: None,
        }
    }

    fn instances(nodes: Vec<CheckServiceNode>) -> Found {
        Found::Instances {
            service: "web".into(),
            ttl: None,
            ordered: false,
            nodes,
        }
    }

    /// `big-1` to `big-<n>` of `fixtures/dns/setup.sh`.
    fn big(n: u16) -> Found {
        let one = |i: u16| {
            let [high, low] = i.to_be_bytes();
            let node = node(&format!("big-{i}"), &format!("10.9.{}.{low}", 2 + high));
            on(node, "", 6000 + i64::from(i))
        };
        instances((1..=n).map(one).collect())
    }

    /// The servers of the recordings.
    fn servers() -> Vec<CheckServiceNode> {
        let one = |i| node(&format!("server-{i}"), &format!("10.89.240.1{i}"));
        (1..=3).map(|i| on(one(i), "", 8300)).collect()
    }

    /// `<owner> <ttl> <type> <data>`, sorted.
    fn lines(records: &[Record]) -> Vec<String> {
        let line = |r: &Record| format!("{} {} {} {}", r.name, r.ttl, r.record_type(), r.data);
        let mut lines: Vec<_> = records.iter().map(line).collect();
        lines.sort();
        lines
    }

    fn counts(m: &Message) -> (usize, usize) {
        (m.answers.len(), m.additionals.len())
    }

    const SOA_LINE: &str = "consul. 0 SOA ns.consul. hostmaster.consul. 7 3600 600 86400 0";

    // req: DNS-002, DNS-003, DNS-004
    #[test]
    fn servers_as_recorded() {
        for (file, dns, count) in [("queries", dns(), 10), ("variant-ttl", ttl(), 3)] {
            let lines = load(file).into_iter();
            let lines: Vec<_> = lines
                .filter(|r| r.query.contains(" SOA ") || r.query.contains(" NS "))
                .collect();
            assert_eq!(lines.len(), count, "{file}");
            for r in lines {
                let Read::Asked(asked) = read(&r.request, r.query.contains(" tcp")) else {
                    panic!("{}", r.query);
                };
                let m = reply(&asked, Found::Servers(Some(servers())), &dns);
                assert_eq!(canon(&m), canon(&r.response), "{file}: {}", r.query);
            }
        }
    }

    // req: DNS-002, DNS-004
    #[test]
    fn sets_of_servers_as_recorded() {
        let zone = Zone::new("consul", "", "m6").unwrap();
        let (dns, rng) = (dns(), SeededRng::new(1));
        let with = Answering {
            dns: &dns,
            zone: &zone,
            serial: 7,
            rng: &rng,
        };
        let long = "n".repeat(64);
        let (mut same, mut kept) = (0, 0);
        for line in load_m6("f15") {
            let query = &line.query;
            if !["consul NS", "consul SOA", "web-1.node.consul NS"]
                .iter()
                .any(|q| query.starts_with(q))
            {
                continue;
            }
            // Those that `health` shows as not critical, with their last byte.
            let up: &[(&str, u8)] = match (&*line.agent, &*line.case) {
                ("t1", "all-up") => &[("t1", 11), ("t2", 12), ("t3", 13)],
                ("t1", _) => &[("t1", 11), ("t2", 12)],
                ("v1", "all-up") => &[("v1", 21), ("v2", 22), ("v3", 23), ("v4", 24), ("v5", 25)],
                ("v1", _) => &[("v1", 21), ("v2", 22), ("v4", 24), ("v5", 25)],
                ("plain", "maintenance") => &[],
                ("plain", _) => &[("plain", 35)],
                ("dash", _) => &[("-dash", 34)],
                ("dot", _) => &[("dot.ted", 31)],
                ("under", _) => &[("under_score", 33)],
                _ => &[(&long, 32)],
            };
            let up = up
                .iter()
                .map(|(n, i)| on(node(n, &format!("10.89.222.{i}")), "", 8300));
            let found = Found::Servers(Some(up.collect()));
            let Read::Asked(asked) = read(&line.request, line.is_tcp()) else {
                panic!("{query}");
            };
            let m = answer(&asked, found, &with);
            if line.agent == "long" {
                // ruling: M6-Q36: without a name for it, where Consul does not reply.
                assert_eq!(m.metadata.response_code, ResponseCode::NoError);
                assert_eq!((m.authorities.len(), m.additionals.len()), (0, 0));
                kept += 1;
                continue;
            }
            let want = line.response.unwrap();
            if line.agent == "v1" {
                // Which three is random.
                let counts =
                    |m: &Message| [&m.answers, &m.authorities, &m.additionals].map(Vec::len);
                assert_eq!(counts(&m), counts(&want), "{} {query}", line.case);
            } else {
                assert_eq!(
                    canon(&m),
                    canon(&want),
                    "{} {} {query}",
                    line.agent,
                    line.case
                );
            }
            same += 1;
        }
        assert_eq!((same, kept), (66, 6));
    }

    // req: DNS-002
    #[test]
    fn servers_that_are_not_read() {
        // ruling: M6-Q33
        let m = reply(
            &ask("consul", RecordType::SOA),
            Found::Servers(None),
            &dns(),
        );
        assert_eq!(lines(&m.answers), [SOA_LINE]);
        assert_eq!((m.authorities.len(), m.additionals.len()), (0, 0));
        assert!(m.metadata.authoritative);
        let m = reply(&ask("consul", RecordType::NS), Found::Servers(None), &dns());
        assert_eq!(m.metadata.response_code, ResponseCode::ServFail);
        assert_eq!(m.all_sections().count(), 0);
        assert!(m.metadata.authoritative);
        // At most three, and each once (dns.md §25).
        let five = (1..=5).map(|i| on(node(&format!("s{i}"), &format!("fd00::{i}")), "", 8300));
        let five: Vec<_> = five.collect();
        let asked = ask("consul", RecordType::NS);
        let twice = Found::Servers(Some([&five[..], &five].concat()));
        assert_eq!(counts(&reply(&over_tcp(asked), twice, &dns())), (3, 3));
        let asked = ask("consul", RecordType::NS);
        let m = reply(&asked, Found::Servers(Some(five)), &dns());
        assert_eq!(counts(&m), (3, 3));
        assert!(m.additionals[0].data.ip_addr().unwrap().is_ipv6());
    }

    // req: DNS-003, DNS-004, SEC-007
    #[test]
    fn srv_cut_as_recorded() {
        use RecordType::{A, ANY, SRV, TXT};
        for seed in 0..20 {
            let rng = SeededRng::new(seed);
            for (limit, srv, a) in [(3, 3, 3), (5, 4, 5), (10, 4, 6)] {
                for enable_truncate in [false, true] {
                    let dns = Dns {
                        udp_answer_limit: limit,
                        a_record_limit: 6,
                        enable_truncate,
                        ..dns()
                    };
                    let get = |kind, edns, tcp, n| {
                        let asked = Asked {
                            edns,
                            tcp,
                            ..ask("big.service.consul", kind)
                        };
                        let m = reply_with(&asked, big(n), &dns, &rng);
                        (counts(&m), m.metadata.truncation)
                    };
                    let cut = enable_truncate;
                    assert_eq!(get(SRV, None, false, 20), ((srv, srv), cut));
                    assert_eq!(get(SRV, Some(512), false, 20).0, (srv, srv));
                    for kind in [A, ANY, TXT] {
                        // dns.md §29: what `a_record_limit` leaves out does not set TC.
                        assert_eq!(get(kind, None, false, 20), ((a, 0), cut && a < 6));
                        assert_eq!(get(kind, Some(4096), false, 20), ((6, 0), false));
                        assert_eq!(get(kind, None, true, 20), ((6, 0), false));
                        assert_eq!(get(kind, None, false, 3), ((3, 0), false));
                    }
                    assert_eq!(get(SRV, Some(4096), false, 20), ((20, 20), false));
                    assert_eq!(get(SRV, None, true, 20), ((20, 20), false));
                    assert_eq!(get(SRV, None, false, 3), ((3, 3), false));
                }
            }
            // ruling: M6-Q31: 0 is no limit, but no more than eight go (dns.md §13.1).
            let none = Dns {
                udp_answer_limit: 0,
                ..dns()
            };
            let m = reply_with(&ask("big.service.consul", A), big(12), &none, &rng);
            assert_eq!(counts(&m), (8, 0));
        }
    }

    // req: DNS-004, SEC-007
    #[test]
    fn size_boundary_over_tcp() {
        // dns.md §13.3: 12 and 4 bytes, the name asked, and 16 for each address. The other sizes are
        // in `replay.rs`.
        for (label, size, count) in [(6, 65527, 4093), (7, 65512, 4092)] {
            let asked = format!("{}.service.consul", "s".repeat(label));
            for enable_truncate in [false, true] {
                let dns = Dns {
                    enable_truncate,
                    ..dns()
                };
                let limited = |n, a_record_limit| {
                    let dns = Dns {
                        a_record_limit,
                        ..dns.clone()
                    };
                    let m = reply(&over_tcp(ask(&asked, RecordType::A)), big(n), &dns);
                    let size = encode(&m, true).unwrap().len();
                    (m.answers.len(), size, m.metadata.truncation)
                };
                let get = |n| limited(n, 0);
                assert_eq!(get(4094), (count, size, enable_truncate));
                assert!(!get(4092).2);
                // ruling: M6-Q40: the size cuts what `a_record_limit` has left.
                assert_eq!(limited(4200, 4094), (count, size, enable_truncate));
                assert!(!limited(4200, 4092).2);
            }
        }
    }

    // req: DNS-004, SEC-007
    #[test]
    fn large_answers_stay_linear() {
        for n in [5000, 20000] {
            for kind in [RecordType::SRV, RecordType::A] {
                let asked = over_tcp(ask("big.service.consul", kind));
                let before = SIZED.get();
                let m = reply(&asked, big(n), &dns());
                // All of them once, then few times what a message can hold at most.
                let looked = SIZED.get() - before;
                assert!(looked < usize::from(n) + 14 * 5041, "{kind} {n}: {looked}");
                let bytes = encode(&m, true).unwrap().len();
                assert!(bytes > 65527 - 100, "{kind} {n}: {bytes}");
            }
        }
    }

    // req: DNS-002, DNS-004, SEC-007
    #[test]
    fn one_answer_is_never_dropped() {
        let v = "v".repeat(200);
        let metas = [("a", &*v), ("b", &*v), ("c", &*v)];
        let found = || Found::Node(Box::new(with_meta("n", "10.0.0.1", &metas)));
        for enable_truncate in [false, true] {
            let dns = Dns {
                enable_truncate,
                ..dns()
            };
            let get = |kind, found| {
                let m = reply(&ask("n.node.consul", kind), found, &dns);
                assert_eq!(m.metadata.response_code, ResponseCode::NoError);
                (counts(&m), m.metadata.truncation)
            };
            // ruling: M6-Q30: the metadata goes. dns.md §13.1: that is no reason for TC.
            assert_eq!(get(RecordType::A, found()), ((1, 0), false));
            assert_eq!(get(RecordType::AAAA, found()), ((0, 0), false));
            assert_eq!(get(RecordType::TXT, found()), ((2, 0), enable_truncate));
            // One of 600 bytes.
            let long = "v".repeat(560);
            let one = || with_meta("n", "10.0.0.1", &[("k", &long)]);
            let found = || Found::Node(Box::new(one()));
            assert_eq!(get(RecordType::TXT, found()), ((1, 0), false));
            // An SRV keeps its address.
            let srv = instances(vec![on(one(), "", 1)]);
            assert_eq!(get(RecordType::SRV, srv), ((1, 1), false));
            // ruling: M6-Q30: no answer over UDP is larger than 4096 bytes, so this one needs TCP.
            let long = "v".repeat(4096);
            let found = || Found::Node(Box::new(with_meta("n", "10.0.0.1", &[("k", &long)])));
            assert_eq!(get(RecordType::TXT, found()), ((0, 0), true));
            let m = reply(
                &over_tcp(ask("n.node.consul", RecordType::TXT)),
                found(),
                &dns,
            );
            assert_eq!((counts(&m), m.metadata.truncation), ((1, 0), false));
        }
    }

    // req: DNS-002, DNS-004
    #[test]
    fn servers_beside_a_soa_are_cut_too() {
        let zone = Zone::new("consul", "", "dc1").unwrap();
        let server = |c: &str| on(node(&c.repeat(63), "10.0.0.1"), "", 8300);
        let dns = Dns {
            enable_truncate: true,
            disable_compression: true,
            ..dns()
        };
        let with = Answering {
            dns: &dns,
            zone: &zone,
            serial: 7,
            rng: &SeededRng::new(1),
        };
        let get = |servers: &[&str]| {
            let set = servers.iter().map(|c| server(c)).collect();
            let m = answer(
                &ask("consul", RecordType::SOA),
                Found::Servers(Some(set)),
                &with,
            );
            let sizes = (m.answers.len(), m.authorities.len(), m.additionals.len());
            (sizes, m.metadata.truncation)
        };
        assert_eq!(get(&["a", "b"]), ((1, 2, 2), false));
        // The SOA stays, and says that it is there; so no TC.
        assert_eq!(get(&["a", "b", "c"]), ((1, 2, 2), false));
    }

    // req: DNS-002
    #[test]
    fn metadata_longer_than_a_string() {
        let value = "v".repeat(600);
        for (value, strings) in [(&value[..], vec![255, 255, 92]), (&value[..253], vec![255])] {
            let found = Found::Node(Box::new(with_meta("n", "10.0.0.1", &[("k", value)])));
            let m = reply(
                &over_tcp(ask("n.node.consul", RecordType::TXT)),
                found,
                &dns(),
            );
            let [
                Record {
                    data: RData::TXT(txt),
                    ..
                },
            ] = &m.answers[..]
            else {
                panic!("{m}");
            };
            assert_eq!(
                txt.txt_data.iter().map(|s| s.len()).collect::<Vec<_>>(),
                strings
            );
            assert_eq!(txt.txt_data.concat(), format!("k={value}").into_bytes());
        }
    }

    // req: DNS-004
    #[test]
    fn every_order_is_as_likely() {
        let rng = SeededRng::new(42);
        let (dns, zone) = (dns(), zone());
        let with = Answering {
            dns: &dns,
            zone: &zone,
            serial: 7,
            rng: &rng,
        };
        let six = |asked: &Asked, found: &dyn Fn() -> Found| {
            let mut orders = BTreeMap::<Vec<String>, f64>::new();
            for _ in 0..6000 {
                let m = answer(asked, found(), &with);
                let order = m.answers.iter().map(|r| r.data.to_string()).collect();
                *orders.entry(order).or_default() += 1.0;
            }
            let off: f64 = orders.values().map(|n| (n - 1000.0).powi(2) / 1000.0).sum();
            // 5 degrees of freedom, p = 0.001
            assert!(orders.len() == 6 && off < 20.5, "{orders:?}");
        };
        six(&ask("big.service.consul", RecordType::A), &|| big(3));
        six(&ask("big.service.consul", RecordType::SRV), &|| big(3));
        six(&ask("consul", RecordType::NS), &|| {
            Found::Servers(Some(servers()))
        });
        six(&ask("n.node.consul", RecordType::TXT), &|| {
            let meta = [("a", "1"), ("b", "2"), ("c", "3")];
            Found::Node(Box::new(with_meta("n", "10.0.0.1", &meta)))
        });
        let mut kept = BTreeMap::<String, u32>::new();
        for _ in 0..6000 {
            for r in answer(&ask("big.service.consul", RecordType::A), big(20), &with).answers {
                *kept.entry(r.data.to_string()).or_default() += 1;
            }
        }
        assert!(
            kept.len() == 20 && kept.values().all(|n| (700..=1100).contains(n)),
            "{kept:?}"
        );
    }

    // req: DNS-003
    #[test]
    fn ttls() {
        use RecordType::{A, PTR, SRV, TXT};
        // dns.md §20
        let dns = ttl();
        let of = |service: &str, ttl| Found::Instances {
            service: service.into(),
            ttl,
            ordered: false,
            nodes: vec![on(node("n", "10.0.0.1"), "", 1)],
        };
        let one = || Found::Node(Box::new(with_meta("n", "10.0.0.1", &[("k", "v")])));
        let v4 = IpAddr::from([10, 0, 0, 1]);
        let table = [
            (A, one(), 5),
            (TXT, one(), 5),
            (A, Found::Address(v4), 5),
            (SRV, Found::Address(v4), 5),
            (PTR, Found::Name(name("n")), 0),
            (SRV, of("web", None), 20),
            (A, of("WEB", None), 20),
            (A, of("other", None), 10),
            (SRV, of("web", Some(7)), 7),
            (SRV, of("web", Some(0)), 0),
        ];
        for (kind, found, ttl) in table {
            let what = format!("{kind} {found:?}");
            let m = reply(&ask("n.consul", kind), found, &dns);
            assert!(m.all_sections().count() > 0, "{what}");
            assert!(m.all_sections().all(|r| r.ttl == ttl), "{what}");
        }
        let get = |service_ttl, service| {
            let dns = Dns {
                service_ttl,
                ..ttl_of_a_node(Duration::from_millis(1999))
            };
            reply(&ask("n.consul", A), of(service, None), &dns).answers[0].ttl
        };
        assert_eq!(get(BTreeMap::new(), "web"), 0);
        // dns.md §20
        let few = |keys: &[(&str, u64)]| {
            let one = |(k, s): &(&str, u64)| ((*k).to_owned(), Duration::from_secs(*s));
            keys.iter().map(one).collect::<BTreeMap<_, _>>()
        };
        let keys = [("*", 1), ("w*", 2), ("web*", 3), ("web2", 4)];
        for (service, ttl) in [("api", 1), ("w", 2), ("WEB", 3), ("webapp", 3), ("Web2", 4)] {
            assert_eq!(get(few(&keys), service), ttl, "{service}");
        }
        assert_eq!(get(few(&keys[1..]), "api"), 0);
        // RFC 2181 §8
        let ever = BTreeMap::from([("*".to_owned(), Duration::MAX)]);
        assert_eq!(get(ever, "web"), 2_147_483_647);
        let dns = Dns {
            soa: Soa {
                min_ttl: u32::MAX,
                ..dns.soa
            },
            ..ttl()
        };
        let m = reply(&ask("n.consul", A), of("web", Some(u32::MAX)), &dns);
        assert_eq!(m.answers[0].ttl, 2_147_483_647);
        let m = reply(&ask("n.consul", A), Found::Nothing, &dns);
        assert_eq!(m.authorities[0].ttl, 2_147_483_647);
        let RData::SOA(soa) = &m.authorities[0].data else {
            panic!("{m}");
        };
        assert_eq!(soa.minimum, 2_147_483_647);
        let dns = ttl_of_a_node(Duration::from_millis(1999));
        assert_eq!(reply(&ask("n.consul", A), one(), &dns).answers[0].ttl, 1);
        // The metadata beside an address.
        let dns = Dns {
            node_meta_txt: true,
            ..ttl()
        };
        let m = reply(&ask("n.consul", A), one(), &dns);
        assert_eq!(lines(&m.additionals), ["n.consul. 5 TXT k=v"]);
        assert_eq!(counts(&reply(&ask("n.consul", A), one(), &ttl())), (1, 0));
    }

    fn ttl_of_a_node(node_ttl: Duration) -> Dns {
        Dns { node_ttl, ..dns() }
    }

    // req: DNS-002
    #[test]
    fn weights() {
        // dns.md §23
        let w = |passing, warning| Some(Box::new(Weights { passing, warning }));
        let table = [
            (None, vec![], 1),
            (None, vec!["warning"], 1),
            (w(5, 2), vec![], 5),
            (w(5, 2), vec!["passing", "passing"], 5),
            (w(5, 2), vec!["passing", "warning"], 2),
            (w(5, 2), vec!["critical"], 5),
            (w(5, 0), vec!["warning"], 0),
            (w(0, 2), vec!["passing"], 1),
            (w(-1, 2), vec!["passing"], 1),
            (w(5, -1), vec!["warning"], 1),
            (w(5, 65536), vec!["warning"], 1),
            (w(65536, 2), vec!["passing"], 1),
        ];
        for (weights, states, want) in table {
            let what = format!("{weights:?} {states:?}");
            let mut one = on(node("n", "10.0.0.1"), "", 70000);
            one.service.as_mut().unwrap().weights = weights;
            let check = |status: &str| HealthCheck {
                status: status.into(),
                ..HealthCheck::default()
            };
            one.checks = Some(states.into_iter().map(check).collect());
            let m = reply(
                &ask("web.service.consul", RecordType::SRV),
                instances(vec![one]),
                &dns(),
            );
            let target = name("n.node.unsu-ref.consul");
            assert_eq!(
                m.answers[0].data,
                RData::SRV(SRV::new(1, want, 4464, target)),
                "{what}"
            );
        }
    }

    // req: DNS-002
    #[test]
    fn duplicates_and_host_names() {
        use RecordType::{A, AAAA, ANY, MX, SRV};
        let v4 = || on(node("a", "10.0.0.1"), "", 1);
        let same = || on(node("b", "10.0.0.2"), "10.0.0.1", 1);
        let v6 = || on(node("c", "fd00::1"), "", 1);
        let host = || on(node("d", "d.example.com"), "", 1);
        let own_host = || on(node("e", "10.0.0.5"), "e.example.com", 1);
        let bad = || on(node("f", "10.0.0.999"), "", 1);
        let own_bad = || on(node("g", "10.0.0.7"), "a b", 1);
        let own_same = || on(node("h", "10.0.0.8"), "10.0.0.8", 1);
        let port = |port| on(with_meta("a", "10.0.0.1", &[("k", "v")]), "", port);
        let nobody = || CheckServiceNode::default();
        let ip = |s: &str| format!("s.consul. 0 {s}");
        let srv = |s: &str| format!("s.consul. 0 SRV 1 1 {s}");
        let cname = || vec![ip("CNAME d.example.com.")];
        // dns.md §4, §22; ruling: M6-Q36 for what is no address
        let table = [
            (A, vec![v4(), same(), v6()], vec![ip("A 10.0.0.1")], vec![]),
            (
                A,
                vec![v4(), host(), own_host()],
                vec![ip("A 10.0.0.1")],
                vec![],
            ),
            (AAAA, vec![v4(), v6()], vec![ip("AAAA fd00::1")], vec![]),
            (AAAA, vec![v4(), host()], cname(), vec![]),
            (
                ANY,
                vec![v4(), v6()],
                vec![ip("A 10.0.0.1"), ip("AAAA fd00::1")],
                vec![],
            ),
            (ANY, vec![host(), host()], cname(), vec![]),
            // dns.md §6: a type without data, also where there is a host name
            (MX, vec![host()], vec![], vec![]),
            (A, vec![bad(), own_bad(), nobody()], vec![], vec![]),
            (SRV, vec![bad(), own_bad(), nobody()], vec![], vec![]),
            (
                SRV,
                vec![v4(), v4(), same()],
                vec![
                    srv("1 0a000001.addr.unsu-ref.consul."),
                    srv("1 a.node.unsu-ref.consul."),
                ],
                vec![
                    "0a000001.addr.unsu-ref.consul. 0 A 10.0.0.1",
                    "a.node.unsu-ref.consul. 0 A 10.0.0.1",
                ],
            ),
            (
                SRV,
                vec![port(1), port(2)],
                vec![
                    srv("1 a.node.unsu-ref.consul."),
                    srv("2 a.node.unsu-ref.consul."),
                ],
                // dns.md §13.1: each target has its own, until something is cut.
                vec![
                    "a.node.unsu-ref.consul. 0 A 10.0.0.1",
                    "a.node.unsu-ref.consul. 0 A 10.0.0.1",
                    "a.node.unsu-ref.consul. 0 TXT k=v",
                    "a.node.unsu-ref.consul. 0 TXT k=v",
                ],
            ),
            (
                SRV,
                vec![host(), own_host()],
                vec![srv("1 d.example.com."), srv("1 e.example.com.")],
                vec![],
            ),
            (
                SRV,
                vec![own_same()],
                vec![srv("1 h.node.unsu-ref.consul.")],
                vec!["h.node.unsu-ref.consul. 0 A 10.0.0.8"],
            ),
        ];
        for (kind, nodes, answers, additionals) in table {
            let what = format!("{kind} {nodes:?}");
            let m = reply(&ask("s.consul", kind), instances(nodes), &dns());
            assert_eq!(lines(&m.answers), answers, "{what}");
            assert_eq!(lines(&m.additionals), additionals, "{what}");
            assert_eq!(
                m.authorities.len(),
                usize::from(answers.is_empty()),
                "{what}"
            );
        }
        // ruling: M6-Q39: two addresses on one node and port are two.
        let two = instances(vec![own_same(), on(node("h", "10.0.0.8"), "10.0.0.9", 1)]);
        let m = reply(&ask("s.consul", SRV), two, &dns());
        assert_eq!(counts(&m), (2, 2));
        // The limit counts distinct records, and nothing else is cut.
        let dns = Dns {
            udp_answer_limit: 1,
            enable_truncate: true,
            ..dns()
        };
        let m = reply(
            &ask("s.consul", A),
            instances(vec![v4(), same(), v4()]),
            &dns,
        );
        assert_eq!((counts(&m), m.metadata.truncation), ((1, 0), false));
    }

    // req: DNS-002
    #[test]
    fn a_node_with_a_lan_ipv4_alone() {
        use RecordType::{A, AAAA, ANY, SRV};
        // ruling: M6-Q36
        let tagged = || Node {
            tagged_addresses: Some([("lan_ipv4".into(), "10.0.0.2".into())].into()),
            ..node("n", "10.0.0.1")
        };
        for (kind, want) in [
            (A, vec!["s.consul. 0 A 10.0.0.2"]),
            (ANY, vec!["s.consul. 0 A 10.0.0.2"]),
            (AAAA, vec![]),
            (
                SRV,
                vec!["s.consul. 0 SRV 1 1 1 0a000002.addr.unsu-ref.consul."],
            ),
        ] {
            let found = instances(vec![on(tagged(), "", 1)]);
            let m = reply(&ask("s.consul", kind), found, &dns());
            assert_eq!(lines(&m.answers), want, "{kind}");
        }
    }

    // req: DNS-002
    #[test]
    fn odd_node_names() {
        // dns.md §21
        let long = "n".repeat(64);
        for (odd, label) in [("a.b", "a.b"), ("a_b", "a_b"), ("ä b", "\\303\\244\\040b")] {
            let got = zone().name(odd, "node", &name("consul")).unwrap();
            assert_eq!(got.to_ascii(), format!("{label}.node.unsu-ref.consul."));
        }
        // ruling: M6-Q36; the metadata has no name that it could have.
        for (none, address, target) in [
            ("", "10.0.0.1", "0a000001"),
            (&long, "fd00::1", "fd000000000000000000000000000001"),
        ] {
            assert_eq!(zone().name(none, "node", &name("consul")), None);
            let one = on(with_meta(none, address, &[("k", "v")]), "", 1);
            let m = reply(
                &ask("s.consul", RecordType::SRV),
                instances(vec![one]),
                &dns(),
            );
            let target = format!("{target}.addr.unsu-ref.consul.");
            assert_eq!(
                lines(&m.answers),
                [format!("s.consul. 0 SRV 1 1 1 {target}")]
            );
            assert_eq!(m.additionals.len(), 1);
            assert_eq!(m.additionals[0].name.to_ascii(), target);
        }
    }

    // req: DNS-002
    #[test]
    fn nodes() {
        use RecordType::{A, AAAA, ANY, MX, SRV, TXT};
        let meta = [("k", "v")];
        let (a, txt) = ("n.consul. 0 A 10.0.0.1", "n.consul. 0 TXT k=v");
        let cname = "n.consul. 0 CNAME d.example.com.";
        // dns.md §4, §5
        let table = [
            ("10.0.0.1", A, vec![a], vec![txt]),
            ("10.0.0.1", AAAA, vec![], vec![txt]),
            ("10.0.0.1", TXT, vec![txt], vec![]),
            ("10.0.0.1", ANY, vec![a, txt], vec![]),
            ("10.0.0.1", SRV, vec![], vec![]),
            ("10.0.0.1", MX, vec![], vec![]),
            ("d.example.com", A, vec![cname], vec![txt]),
            ("d.example.com", ANY, vec![cname], vec![]),
            ("d.example.com", SRV, vec![], vec![]),
            ("", A, vec![], vec![txt]),
            ("", ANY, vec![txt], vec![]),
        ];
        for (address, kind, answers, additionals) in table {
            let found = Found::Node(Box::new(with_meta("n", address, &meta)));
            let m = reply(&ask("n.consul", kind), found, &dns());
            assert_eq!(lines(&m.answers), answers, "{address} {kind}");
            assert_eq!(lines(&m.additionals), additionals, "{address} {kind}");
            assert_eq!(m.authorities.len(), 0, "{address} {kind}");
        }
    }

    // req: DNS-002
    #[test]
    fn addresses_and_pointers() {
        use RecordType::{A, AAAA, ANY, PTR, SRV};
        let (v4, v6) = (IpAddr::from([10, 0, 0, 1]), "fd00::1".parse().unwrap());
        for (ip, kind, counted) in [
            (v4, A, (1, 0)),
            (v4, ANY, (1, 0)),
            (v4, AAAA, (0, 1)),
            (v4, SRV, (0, 1)),
            (v6, AAAA, (1, 0)),
            (v6, A, (0, 1)),
        ] {
            let m = reply(&ask("x.addr.consul", kind), Found::Address(ip), &dns());
            assert_eq!(counts(&m), counted, "{ip} {kind}");
            assert_eq!(m.all_sections().next().unwrap().data.ip_addr(), Some(ip));
        }
        // dns.md §10: the type is ignored.
        for kind in [PTR, A] {
            let m = reply(
                &ask("1.0.0.10.in-addr.arpa", kind),
                Found::Name(name("n.consul")),
                &dns(),
            );
            assert_eq!(
                lines(&m.answers),
                ["1.0.0.10.in-addr.arpa. 0 PTR n.consul."]
            );
        }
    }

    // req: DNS-002, SEC-007
    #[test]
    fn what_is_no_answer_fits_or_goes() {
        let label = "d".repeat(63);
        // With it the name asked has 255 bytes, the most there are (RFC 1035 §3.1).
        let domain = format!("{label}.{label}.{label}.{}", "d".repeat(47));
        let zone = Zone::new(&domain, "", "dc1").unwrap();
        let dns = Dns {
            disable_compression: true,
            enable_truncate: true,
            ..dns()
        };
        let asked = || ask(&format!("0a000001.addr.{domain}"), RecordType::AAAA);
        let reply = |asked: Asked, found| {
            let with = Answering {
                dns: &dns,
                zone: &zone,
                serial: 7,
                rng: &SeededRng::new(1),
            };
            let m = answer(&asked, found, &with);
            assert!(encode(&m, false).unwrap().len() <= asked.room());
            let md = m.metadata;
            let others = m.authorities.len() + m.additionals.len();
            (md.response_code, md.truncation, m.answers.len(), others)
        };
        let address = || Found::Address([10, 0, 0, 1].into());
        let none = ResponseCode::NXDomain;
        assert_eq!(reply(asked(), Found::Nothing), (none, false, 0, 0));
        assert_eq!(
            reply(asked(), address()),
            (ResponseCode::NoError, false, 0, 0)
        );
        // dns.md §24: a SOA beside a name, which is an answer and stays.
        let pointer = || Found::Name(asked().query.name);
        let soa_of = |name: &str| ask(name, RecordType::SOA);
        let owner = "1.0.0.10.in-addr.arpa";
        assert_eq!(
            reply(soa_of(owner), pointer()),
            (ResponseCode::NoError, false, 1, 0)
        );
        assert_eq!(
            reply(over_tcp(soa_of(owner)), pointer()),
            (ResponseCode::NoError, false, 1, 1)
        );
        // Where there is room, they stay.
        assert_eq!(
            reply(over_tcp(asked()), Found::Nothing),
            (none, false, 0, 1)
        );
        assert_eq!(
            reply(over_tcp(asked()), address()),
            (ResponseCode::NoError, false, 0, 1)
        );
    }

    // req: DNS-002, SEC-007
    #[test]
    fn negative_answers() {
        use RecordType::{A, AAAA, AXFR, MX, SRV};
        let v4 = || on(node("n", "10.0.0.1"), "", 1);
        let one = || Found::Node(Box::new(node("n", "10.0.0.1")));
        // The code, AA, and whether there is a SOA (dns.md §6, §15).
        let table = [
            (A, Found::Nothing, 3, true, true),
            (SRV, Found::Nothing, 3, true, true),
            (A, instances(vec![]), 3, true, true),
            (AAAA, instances(vec![v4()]), 0, true, true),
            (MX, instances(vec![v4()]), 0, true, true),
            (AAAA, one(), 0, true, false),
            (SRV, one(), 0, true, false),
            (A, Found::Empty, 0, true, false),
            (A, Found::Outside, 5, false, false),
            (A, Found::Failed, 2, true, false),
            // dns.md §14
            (AXFR, Found::Transfer, 4, true, false),
        ];
        for (kind, found, code, aa, soa) in table {
            let what = format!("{kind} {found:?}");
            let asked = Asked {
                rd: false,
                edns: Some(1232),
                ..ask("X.consul", kind)
            };
            let m = reply(&asked, found, &dns());
            let md = &m.metadata;
            assert_eq!(
                (u16::from(md.response_code), md.authoritative),
                (code, aa),
                "{what}"
            );
            assert!(!md.recursion_desired && !md.recursion_available && !md.truncation);
            assert_eq!(
                lines(&m.authorities),
                vec![SOA_LINE; usize::from(soa)],
                "{what}"
            );
            assert_eq!(counts(&m), (0, 0), "{what}");
            // The question comes back as it was, and an OPT for an OPT, but for REFUSED (dns.md
            // §13.2).
            assert_eq!(m.queries[0].name.to_ascii(), "X.consul.");
            let size = (code != 5).then_some(4096);
            assert_eq!(m.edns.map(|e| e.max_payload()), size, "{what}");
        }
    }
}
