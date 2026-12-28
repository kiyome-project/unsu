//! What was found to a message. Pure: no clock, no I/O, and randomness only from the caller.

use std::collections::HashSet;
use std::net::IpAddr;
use std::time::Duration;

use hickory_proto::op::{Message, OpCode, ResponseCode};
use hickory_proto::rr::rdata::{CNAME, NS, PTR, SOA, SRV, TXT};
use hickory_proto::rr::{Name, RData, Record, RecordType};
use hickory_proto::serialize::binary::BinEncodable;
use kiyome_core::{Rng, rng::shuffle};
use unsu_config::Dns;
use unsu_state::fold;
use unsu_structs::{CheckServiceNode, HealthCheck, Node, NodeService};

use crate::lookup::{Zone, dns_name};
use crate::packet::{Asked, encode, opt};

/// What a lookup found.
#[derive(Debug)]
pub(crate) enum Found {
    Node(Box<Node>),
    /// The instances to answer with; none is NXDOMAIN. `ttl` is the query's own.
    Instances {
        service: String,
        ttl: Option<u32>,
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
        // ruling: M6-Q18: a SOA does without the set.
        Found::Servers(None) if kind != RecordType::SOA => Found::Failed,
        found => found,
    };
    let mut m = Message::response(asked.id, OpCode::Query);
    m.metadata.recursion_desired = asked.rd;
    m.metadata.authoritative = !matches!(found, Found::Outside | Found::Failed);
    m.queries.push(asked.query.clone());
    m.edns = asked.edns.map(|_| opt());
    let mut reply = Reply {
        left: asked.room().saturating_sub(size(&m)),
        message: m,
        owner: &asked.query.name,
        kind,
        count: usize::MAX,
        cut: false,
        with,
    };
    match found {
        Found::Node(node) => reply.node(&node),
        Found::Instances { nodes, .. } if nodes.is_empty() => {
            reply.negative(ResponseCode::NXDomain);
        }
        Found::Instances {
            service,
            ttl,
            nodes,
        } => {
            // ruling: M6-Q11
            let limits = [
                (asked.is_small(), with.dns.udp_answer_limit),
                (kind != RecordType::SRV, with.dns.a_record_limit),
            ];
            let limits = limits
                .iter()
                .filter(|(counts, limit)| *counts && *limit > 0);
            if let Some((_, limit)) = limits.min_by_key(|(_, limit)| limit) {
                reply.count = usize::try_from(*limit).unwrap_or(usize::MAX);
            }
            let ttl = ttl.map_or_else(|| service_ttl(with.dns, &service), held);
            reply.instances(&nodes, ttl);
        }
        Found::Address(ip) => {
            let record = address_record(reply.owner, seconds(with.dns.node_ttl), ip);
            if is_of(ip, kind) {
                reply.add(answers, record, vec![]);
            } else {
                reply.additional(vec![record]);
            }
        }
        // ruling: M6-Q19
        Found::Name(name) => {
            let record = Record::from_rdata(reply.owner.clone(), 0, RData::PTR(PTR(name)));
            reply.add(answers, record, vec![]);
        }
        Found::Servers(nodes) => reply.servers(&nodes.unwrap_or_default()),
        Found::Empty => {}
        Found::Nothing => reply.negative(ResponseCode::NXDomain),
        Found::Outside => reply.message.metadata.response_code = ResponseCode::Refused,
        Found::Failed => reply.message.metadata.response_code = ResponseCode::ServFail,
    }
    let mut m = reply.message;
    // ruling: M6-Q11: an answer that lost all it had does not say that nothing is there.
    m.metadata.truncation = reply.cut && (with.dns.enable_truncate || m.answers.is_empty());
    m
}

/// A reply that is being built, and never larger than the client takes.
struct Reply<'a> {
    message: Message,
    /// The name asked, which owns the answers.
    owner: &'a Name,
    kind: RecordType,
    /// Bytes that are left, without compression.
    left: usize,
    /// The most answers.
    count: usize,
    /// Whether an answer was left out.
    cut: bool,
    with: &'a Answering<'a>,
}

type Section = fn(&mut Message) -> &mut Vec<Record>;

fn answers(m: &mut Message) -> &mut Vec<Record> {
    &mut m.answers
}

fn authorities(m: &mut Message) -> &mut Vec<Record> {
    &mut m.authorities
}

impl Reply<'_> {
    /// Adds a record with those that belong to it, all or none; but the first answer goes without
    /// what does not fit. `false` once nothing more is to be added (ruling: M6-Q11).
    fn add(&mut self, section: Section, record: Record, with: Vec<Record>) -> bool {
        let sizes: Vec<_> = with.iter().map(size).collect();
        let own = size(&record);
        let there = self.message.answers.len();
        let needed = if there == 0 {
            own
        } else {
            own + sizes.iter().sum::<usize>()
        };
        if there >= self.count || needed > self.left {
            self.cut = true;
            return false;
        }
        self.left -= own;
        section(&mut self.message).push(record);
        self.fill(with.into_iter().zip(sizes));
        true
    }

    /// Additional records in order, up to the first that does not fit (ruling: M6-Q11).
    fn additional(&mut self, records: Vec<Record>) {
        self.fill(records.into_iter().map(|r| {
            let size = size(&r);
            (r, size)
        }));
    }

    fn fill(&mut self, records: impl Iterator<Item = (Record, usize)>) {
        for (record, size) in records {
            if size > self.left {
                return;
            }
            self.left -= size;
            self.message.additionals.push(record);
        }
    }

    /// The code, and the SOA if it fits (dns.md §6).
    fn negative(&mut self, code: ResponseCode) {
        self.message.metadata.response_code = code;
        let soa = self.soa();
        if size(&soa) <= self.left {
            self.message.authorities.push(soa);
        }
    }

    /// dns.md §5
    fn soa(&self) -> Record {
        let (soa, zone) = (self.with.dns.soa, self.with.zone);
        let ttl = held(soa.min_ttl);
        // Intervals are signed on the wire and in hickory-proto.
        let signed = |n: u32| i32::try_from(n).unwrap_or(i32::MAX);
        let data = SOA::new(
            zone.mname.clone(),
            zone.rname.clone(),
            self.with.serial,
            signed(soa.refresh),
            signed(soa.retry),
            signed(soa.expire),
            ttl,
        );
        Record::from_rdata(zone.domain.clone(), ttl, RData::SOA(data))
    }

    /// A node by its name (dns.md §4, §5).
    fn node(&mut self, node: &Node) {
        let ttl = seconds(self.with.dns.node_ttl);
        let address = Address::parse(&node.address);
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
        let (texts, additional) = match self.kind {
            RecordType::A | RecordType::AAAA => {
                (vec![], self.additional_texts(self.owner, ttl, node))
            }
            RecordType::TXT => (self.texts(self.owner, ttl, node), vec![]),
            RecordType::ANY if !hosted => (self.texts(self.owner, ttl, node), vec![]),
            _ => (vec![], vec![]),
        };
        match record {
            Some(record) => {
                self.add(answers, record, additional);
            }
            None => self.additional(additional),
        }
        for text in texts {
            if !self.add(answers, text, vec![]) {
                break;
            }
        }
    }

    /// The metadata of a node, shuffled (dns.md §8).
    fn texts(&self, owner: &Name, ttl: u32, node: &Node) -> Vec<Record> {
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

    fn additional_texts(&self, owner: &Name, ttl: u32, node: &Node) -> Vec<Record> {
        if self.with.dns.node_meta_txt {
            self.texts(owner, ttl, node)
        } else {
            vec![]
        }
    }

    /// The instances of a service or a query (dns.md §4, §5).
    fn instances(&mut self, nodes: &[CheckServiceNode], ttl: u32) {
        let mut nodes: Vec<_> = nodes.iter().filter_map(Instance::new).collect();
        shuffle(self.with.rng, &mut nodes);
        match self.kind {
            RecordType::SRV => self.srv(&nodes, ttl),
            // dns.md §5: TXT is answered as A.
            RecordType::TXT => self.addresses(&nodes, ttl, RecordType::A),
            kind if by_address(kind) => self.addresses(&nodes, ttl, kind),
            _ => {}
        }
        if self.message.answers.is_empty() && !self.cut {
            self.negative(ResponseCode::NoError);
        }
    }

    /// Each address once; a host name only if there is no address (ruling: M6-Q16).
    fn addresses(&mut self, nodes: &[Instance<'_>], ttl: u32, kind: RecordType) {
        let mut seen = HashSet::new();
        let mut host = None;
        for instance in nodes {
            match instance.address() {
                Some(Address::Ip(ip)) if is_of(ip, kind) && seen.insert(ip) => {
                    if !self.add(answers, address_record(self.owner, ttl, ip), vec![]) {
                        return;
                    }
                }
                Some(Address::Host(name)) => host = host.or(Some(name)),
                _ => {}
            }
        }
        if let Some(host) = host.filter(|_| seen.is_empty()) {
            self.add(answers, host_record(self.owner, ttl, host), vec![]);
        }
    }

    fn srv(&mut self, nodes: &[Instance<'_>], ttl: u32) {
        let (mut seen, mut targets) = (HashSet::new(), HashSet::new());
        for instance in nodes {
            let Some((target, ip, named)) = instance.target(self.with.zone) else {
                continue;
            };
            // dns.md §4: the priority is 1.
            let port = u16::try_from(instance.service.port).unwrap_or(0);
            let data = RData::SRV(SRV::new(1, instance.weight(), port, target.clone()));
            if !seen.insert(data.clone()) {
                continue;
            }
            let mut additional = vec![];
            if let Some(ip) = ip.filter(|_| targets.insert(target.clone())) {
                additional.push(address_record(&target, ttl, ip));
                if named {
                    additional.extend(self.additional_texts(&target, ttl, instance.node));
                }
            }
            let record = Record::from_rdata(self.owner.clone(), ttl, data);
            if !self.add(answers, record, additional) {
                return;
            }
        }
    }

    /// The SOA with the set of servers beside it, or the set (dns.md §5; ruling: M6-Q18).
    fn servers(&mut self, nodes: &[CheckServiceNode]) {
        let ttl = seconds(self.with.dns.node_ttl);
        let mut section: Section = answers;
        if self.kind == RecordType::SOA {
            let soa = self.soa();
            if !self.add(answers, soa, vec![]) {
                return;
            }
            section = authorities;
        }
        let mut nodes: Vec<_> = nodes.iter().filter_map(|n| n.node.as_deref()).collect();
        shuffle(self.with.rng, &mut nodes);
        let mut seen = HashSet::new();
        for node in nodes {
            let zone = self.with.zone;
            let Some(name) = node_name(&node.node, zone).filter(|n| seen.insert(n.clone())) else {
                continue;
            };
            let glue = match Address::parse(&node.address) {
                Some(Address::Ip(ip)) => vec![address_record(&name, ttl, ip)],
                _ => vec![],
            };
            let record = Record::from_rdata(zone.domain.clone(), ttl, RData::NS(NS(name)));
            if !self.add(section, record, glue) {
                return;
            }
        }
        if self.message.answers.is_empty() {
            self.negative(ResponseCode::NoError);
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
    fn address(&self) -> Option<Address> {
        let own = &self.service.address;
        Address::parse(if own.is_empty() {
            &self.node.address
        } else {
            own
        })
    }

    /// Where its SRV points to, the address of that name, and whether it is the name of the node:
    /// a service with another address than its node has `<hex>.addr`, and one with a host name
    /// that (dns.md §4).
    fn target(&self, zone: &Zone) -> Option<(Name, Option<IpAddr>, bool)> {
        match self.address()? {
            Address::Host(host) => Some((host, None, false)),
            Address::Ip(ip) => {
                let of_node = Address::parse(&self.node.address) == Some(Address::Ip(ip));
                let node = of_node.then(|| node_name(&self.node.node, zone)).flatten();
                let named = node.is_some();
                let name = node.or_else(|| address_name(ip, zone))?;
                Some((name, Some(ip), named))
            }
        }
    }

    /// ruling: M6-Q17
    fn weight(&self) -> u16 {
        let Some(weights) = &self.service.weights else {
            return 1;
        };
        let weight = if self.checks.iter().any(|c| c.status == "warning") {
            weights.warning
        } else {
            weights.passing
        };
        u16::try_from(weight.max(0)).unwrap_or(u16::MAX)
    }
}

/// The address of a node or a service.
#[derive(Debug, PartialEq)]
enum Address {
    Ip(IpAddr),
    Host(Name),
}

impl Address {
    /// `None` for one that is neither (ruling: M6-Q15).
    fn parse(s: &str) -> Option<Self> {
        if let Ok(ip) = s.parse() {
            return Some(Self::Ip(ip));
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

/// Of the service, else of `*`, else 0 (ruling: M6-Q19).
fn service_ttl(dns: &Dns, service: &str) -> u32 {
    let ttls = &dns.service_ttl;
    let ttl = ttls.get(&fold(service)).or_else(|| ttls.get("*"));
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

/// The name of a node, as one label (ruling: M6-Q15); `None` for one that DNS cannot carry.
pub(crate) fn node_name(node: &str, zone: &Zone) -> Option<Name> {
    name_in(zone, node, "node")
}

/// The same of a service.
pub(crate) fn service_name(service: &str, zone: &Zone) -> Option<Name> {
    name_in(zone, service, "service")
}

fn address_name(ip: IpAddr, zone: &Zone) -> Option<Name> {
    let hex = match ip {
        IpAddr::V4(ip) => format!("{:08x}", u32::from(ip)),
        IpAddr::V6(ip) => format!("{:032x}", u128::from(ip)),
    };
    name_in(zone, &hex, "addr")
}

/// `<label>.<kind>.<dc>.<domain>` (dns.md §3).
fn name_in(zone: &Zone, label: &str, kind: &str) -> Option<Name> {
    let labels = [label, kind, &zone.datacenter].map(str::as_bytes);
    Name::from_labels(labels.into_iter().chain(&zone.domain)).ok()
}

/// The bytes of a message or a record without compression.
fn size(part: &impl BinEncodable) -> usize {
    #[cfg(test)]
    tests::SIZED.with(|n| n.set(n.get() + 1));
    // What cannot be encoded fits nowhere.
    encode(part, false).map_or(usize::from(u16::MAX) + 1, |bytes| bytes.len())
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::collections::BTreeMap;
    use std::time::Duration;

    use hickory_proto::op::Query;
    use kiyome_testkit::SeededRng;
    use unsu_config::Soa;
    use unsu_structs::Weights;

    use super::*;
    use crate::packet::{Read, read};
    use crate::recording::{canon, load};

    thread_local! {
        /// How often [`size`] ran.
        pub(super) static SIZED: Cell<usize> = const { Cell::new(0) };
    }

    /// The defaults (config.md §5.5).
    fn dns() -> Dns {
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
            query: Query::query(name(asked), kind),
            edns: None,
            tcp: false,
        }
    }

    fn over_tcp(asked: Asked) -> Asked {
        Asked { tcp: true, ..asked }
    }

    fn zone() -> Zone {
        Zone::new("consul", "unsu-ref").unwrap()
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
        assert!(encode(&m, false).unwrap().len() <= asked.room());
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

    // req: DNS-002
    #[test]
    fn servers_that_are_not_read() {
        // ruling: M6-Q18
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
        assert!(!m.metadata.authoritative);
        // None of them has a name for DNS.
        let odd = Found::Servers(Some(vec![on(node("", "10.0.0.1"), "", 8300)]));
        let m = reply(&ask("consul", RecordType::NS), odd, &dns());
        assert_eq!(
            (counts(&m), lines(&m.authorities)),
            ((0, 0), vec![SOA_LINE.into()])
        );
        // The set is whole, whatever `udp_answer_limit` says, and names each server once.
        let five = (1..=5).map(|i| on(node(&format!("s{i}"), &format!("fd00::{i}")), "", 8300));
        let five: Vec<_> = five.collect();
        let asked = ask("consul", RecordType::NS);
        let twice = Found::Servers(Some([&five[..], &five].concat()));
        assert_eq!(counts(&reply(&over_tcp(asked), twice, &dns())), (5, 5));
        let asked = ask("consul", RecordType::NS);
        let m = reply(&asked, Found::Servers(Some(five)), &dns());
        assert_eq!(counts(&m), (5, 5));
        assert!(lines(&m.additionals)[0].starts_with("s1.node.unsu-ref.consul. 0 AAAA fd00::1"));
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
                        assert_eq!(get(kind, None, false, 20), ((a, 0), cut));
                        assert_eq!(get(kind, Some(4096), false, 20), ((6, 0), cut));
                        assert_eq!(get(kind, None, true, 20), ((6, 0), cut));
                        assert_eq!(get(kind, None, false, 3), ((3, 0), false));
                    }
                    assert_eq!(get(SRV, Some(4096), false, 20), ((20, 20), false));
                    assert_eq!(get(SRV, None, true, 20), ((20, 20), false));
                    assert_eq!(get(SRV, None, false, 3), ((3, 3), false));
                }
            }
            // ruling: M6-Q11: 0 is no limit.
            let none = Dns {
                udp_answer_limit: 0,
                ..dns()
            };
            let m = reply_with(&ask("big.service.consul", A), big(12), &none, &rng);
            assert_eq!(counts(&m), (12, 0));
        }
    }

    // req: DNS-004, SEC-007
    #[test]
    fn size_boundary() {
        // Two pairs of 30 bytes, the name asked, and twice the target, which is 23 bytes longer
        // than its node; with the question and the header 76 + 3 * asked + 4 * target.
        for (label, node_label, size, count) in [(23, 56, 512, 2), (22, 57, 513, 1)] {
            let nodes = ["a", "b"].map(|c| on(node(&c.repeat(node_label), "10.0.0.1"), "", 1));
            let asked = format!("{}.service.consul", "s".repeat(label));
            let asked = || ask(&asked, RecordType::SRV);
            let whole = reply(&over_tcp(asked()), instances(nodes.to_vec()), &dns());
            assert_eq!(encode(&whole, false).unwrap().len(), size);
            let m = reply(&asked(), instances(nodes.to_vec()), &dns());
            assert_eq!(counts(&m), (count, count));
        }
    }

    // req: DNS-004, SEC-007
    #[test]
    fn large_answers_fit_and_stay_linear() {
        for n in [5000, 20000] {
            for (kind, sections) in [(RecordType::SRV, 2), (RecordType::A, 1)] {
                let asked = over_tcp(ask("big.service.consul", kind));
                let before = SIZED.get();
                let m = reply(&asked, big(n), &dns());
                let records = m.all_sections().count();
                // The message without records, and the pair that no longer fits.
                assert!(SIZED.get() - before <= records + 1 + sections, "{kind} {n}");
                let bytes = encode(&m, false).unwrap().len();
                assert!(bytes > 65535 - 200, "{kind} {n}: {bytes}");
                assert_eq!(m.answers.len() * sections, records);
            }
        }
    }

    // req: DNS-002, DNS-004
    #[test]
    fn nothing_fits_sets_tc() {
        let v = "v".repeat(200);
        let metas = [("a", &*v), ("b", &*v), ("c", &*v)];
        let found = || Found::Node(Box::new(with_meta("n", "10.0.0.1", &metas)));
        for enable_truncate in [false, true] {
            let dns = Dns {
                enable_truncate,
                ..dns()
            };
            let m = reply(&ask("n.node.consul", RecordType::A), found(), &dns);
            // What the client did not ask for is no reason to ask again (RFC 2181 §9).
            assert_eq!((counts(&m), m.metadata.truncation), ((1, 1), false));
            let m = reply(&ask("n.node.consul", RecordType::AAAA), found(), &dns);
            assert_eq!((counts(&m), m.metadata.truncation), ((0, 2), false));
            let m = reply(&ask("n.node.consul", RecordType::TXT), found(), &dns);
            assert_eq!(
                (counts(&m), m.metadata.truncation),
                ((2, 0), enable_truncate)
            );
        }
        let long = "v".repeat(512);
        let found = || Found::Node(Box::new(with_meta("n", "10.0.0.1", &[("k", &long)])));
        let asked = ask("n.node.consul", RecordType::TXT);
        let m = reply(&asked, found(), &dns());
        assert_eq!((counts(&m), m.metadata.truncation), ((0, 0), true));
        assert_eq!(m.metadata.response_code, ResponseCode::NoError);
        let m = reply(&over_tcp(asked), found(), &dns());
        assert_eq!((counts(&m), m.metadata.truncation), ((1, 0), false));
        // An SRV keeps its address.
        let one = on(with_meta("n", "10.0.0.1", &[("k", &long)]), "", 1);
        let m = reply(
            &ask("web.service.consul", RecordType::SRV),
            instances(vec![one]),
            &dns(),
        );
        assert_eq!(
            lines(&m.additionals),
            ["n.node.unsu-ref.consul. 0 A 10.0.0.1"]
        );
        // Room for the metadata, but not for the address, which comes first (ruling: M6-Q11).
        let one = on(with_meta(&"n".repeat(63), "fd00::1", &[("k", "v")]), "", 1);
        let asked = format!("{0}.{0}.service.consul", "s".repeat(63));
        let m = reply(&ask(&asked, RecordType::SRV), instances(vec![one]), &dns());
        assert_eq!(counts(&m), (1, 0));
        assert_eq!(512 - encode(&m, false).unwrap().len(), 106);
        // Two names of 250 bytes: no answer, and no SOA, which would say that there is none.
        let long = |end: &str| format!("{}.{end}", [&*"l".repeat(58); 4].join("."));
        let one = on(node("n", &long("example.com")), "", 1);
        let asked = ask(&long("service.consul"), RecordType::SRV);
        let m = reply(&asked, instances(vec![one]), &dns());
        assert!(m.metadata.truncation);
        assert_eq!(m.all_sections().count(), 0);
        // A name and a domain so long that the SOA does not fit: the code stays.
        let domain = [&*"d".repeat(63); 3].join(".");
        let zone = Zone::new(&domain, "dc1").unwrap();
        let with = Answering {
            dns: &dns(),
            zone: &zone,
            serial: 7,
            rng: &SeededRng::new(1),
        };
        let m = answer(
            &ask(&format!("x.{domain}"), RecordType::A),
            Found::Nothing,
            &with,
        );
        assert_eq!(
            (m.metadata.response_code, m.metadata.truncation),
            (ResponseCode::NXDomain, false)
        );
        assert_eq!(m.all_sections().count(), 0);
        let asked = ask(&format!("x.{domain}"), RecordType::SOA);
        let m = answer(&asked, Found::Servers(Some(servers())), &with);
        assert_eq!((m.metadata.truncation, m.all_sections().count()), (true, 0));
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
        // ruling: M6-Q19
        let dns = ttl();
        let of = |service: &str, ttl| Found::Instances {
            service: service.into(),
            ttl,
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
        // ruling: M6-Q17
        let w = |passing, warning| Some(Box::new(Weights { passing, warning }));
        let table = [
            (None, vec![], 1),
            (None, vec!["warning"], 1),
            (w(5, 2), vec![], 5),
            (w(5, 2), vec!["passing", "passing"], 5),
            (w(5, 2), vec!["passing", "warning"], 2),
            (w(5, 2), vec!["critical"], 5),
            (w(0, 2), vec!["passing"], 0),
            (w(-1, 2), vec!["passing"], 0),
            (w(70000, 2), vec!["passing"], 65535),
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
            // A port that is none is 0.
            let target = name("n.node.unsu-ref.consul");
            assert_eq!(
                m.answers[0].data,
                RData::SRV(SRV::new(1, want, 0, target)),
                "{what}"
            );
        }
    }

    // req: DNS-002
    #[test]
    fn duplicates_and_host_names() {
        use RecordType::{A, AAAA, ANY, SRV};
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
        // ruling: M6-Q16, M6-Q15; dns.md §4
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
                vec![
                    "a.node.unsu-ref.consul. 0 A 10.0.0.1",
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
    fn odd_node_names() {
        // ruling: M6-Q15
        let long = "n".repeat(64);
        for (odd, label) in [
            ("a.b", "a\\.b"),
            ("a_b", "a_b"),
            ("ä b", "\\303\\244\\040b"),
        ] {
            let got = node_name(odd, &zone()).unwrap();
            assert_eq!(got.num_labels(), 4);
            assert_eq!(got.to_ascii(), format!("{label}.node.unsu-ref.consul."));
        }
        for (none, address, target) in [
            ("", "10.0.0.1", "0a000001"),
            (&long, "fd00::1", "fd000000000000000000000000000001"),
        ] {
            assert_eq!(node_name(none, &zone()), None);
            assert_eq!(service_name(none, &zone()), None);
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
        let web = service_name("web", &zone()).unwrap();
        assert_eq!(web.to_ascii(), "web.service.unsu-ref.consul.");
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
    fn negative_answers() {
        use RecordType::{A, AAAA, MX, SRV};
        let v4 = || on(node("n", "10.0.0.1"), "", 1);
        let one = || Found::Node(Box::new(node("n", "10.0.0.1")));
        // The code, AA, and whether there is a SOA (dns.md §6; ruling: M6-Q10).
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
            (A, Found::Failed, 2, false, false),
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
            // The question comes back as it was, and an OPT for an OPT.
            assert_eq!(m.queries[0].name.to_ascii(), "X.consul.");
            assert_eq!(m.edns.map(|e| e.max_payload()), Some(4096));
        }
    }
}
