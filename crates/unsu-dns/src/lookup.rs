//! A name to what it asks for.

use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use hickory_proto::rr::Name;

/// A `domain` or `alt_domain`, by its key, that DNS cannot serve: the root would make unsu claim
/// every name (ruling: M6-Q26).
#[derive(Debug, PartialEq, Eq)]
pub struct BadDomain(pub &'static str);

impl fmt::Display for BadDomain {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // unsu text
        write!(f, "{} must be a DNS name other than the root", self.0)
    }
}

impl std::error::Error for BadDomain {}

/// What this server answers for.
#[derive(Debug)]
pub(crate) struct Zone {
    pub domain: Domain,
    /// Another name for it.
    alt: Option<Domain>,
    datacenter: String,
}

/// A domain in lower case, with the last dot (dns.md §18).
#[derive(Debug)]
pub(crate) struct Domain {
    pub name: Name,
    /// The names in the SOA (dns.md §5).
    pub mname: Name,
    pub rname: Name,
}

impl Domain {
    fn new(key: &'static str, value: &str) -> Result<Self, BadDomain> {
        let name = dns_name(value).ok_or(BadDomain(key))?.to_lowercase();
        let below = |label: &str| name.prepend_label(label).map_err(|_| BadDomain(key));
        Ok(Self {
            mname: below("ns")?,
            rname: below("hostmaster")?,
            name,
        })
    }
}

impl Zone {
    /// `alt` is empty if there is none.
    pub(crate) fn new(domain: &str, alt: &str, datacenter: &str) -> Result<Self, BadDomain> {
        let alt = (!alt.is_empty()).then(|| Domain::new("alt_domain", alt));
        Ok(Self {
            domain: Domain::new("domain", domain)?,
            alt: alt.transpose()?,
            datacenter: datacenter.to_owned(),
        })
    }

    /// The domain that `name` ends with, the longer one if it is both.
    pub(crate) fn of(&self, name: &Name) -> Option<&Domain> {
        let both = self.alt.iter().chain([&self.domain]);
        both.filter(|d| d.name.zone_of(name))
            .max_by_key(|d| d.name.num_labels())
    }

    /// `<name>.<kind>.<dc>.<domain>` (dns.md §3), with a label for each part of `name` between dots
    /// (§21); `None` for one that DNS cannot carry (ruling: M6-Q36).
    pub(crate) fn name(&self, name: &str, kind: &str, domain: &Name) -> Option<Name> {
        let labels = name.split('.').chain([kind, &self.datacenter]);
        Name::from_labels(labels.map(str::as_bytes).chain(domain)).ok()
    }
}

/// `s` as the name of a host or a domain, with or without the last dot; `None` for anything else,
/// the root too.
pub(crate) fn dns_name(s: &str) -> Option<Name> {
    let known = |b: u8| b.is_ascii_alphanumeric() || b"-_.".contains(&b);
    let mut name = Name::from_ascii(s).ok().filter(|_| s.bytes().all(known))?;
    name.set_fqdn(true);
    (!name.is_root()).then_some(name)
}

/// What a name asks for. Names are as they came (dns.md §21).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Lookup {
    Node(String),
    Service {
        name: String,
        tag: Option<String>,
    },
    Query(String),
    Address(IpAddr),
    Reverse(IpAddr),
    Virtual,
    /// Under the domain or a reverse zone, and nothing that can be there: NXDOMAIN.
    Unknown,
    Outside,
}

impl Lookup {
    /// It in lower case, as names are the same in any (dns.md §21).
    pub(crate) fn folded(&self) -> Self {
        let lower = |s: &String| s.to_ascii_lowercase();
        match self {
            Self::Node(name) => Self::Node(lower(name)),
            Self::Service { name, tag } => Self::Service {
                name: lower(name),
                tag: tag.as_ref().map(lower),
            },
            Self::Query(name) => Self::Query(lower(name)),
            other => other.clone(),
        }
    }
}

pub(crate) fn lookup(name: &Name, zone: &Zone) -> Lookup {
    let labels: Vec<&[u8]> = name.iter().collect();
    let known = |found: Option<Lookup>| found.unwrap_or(Lookup::Unknown);
    let domain = zone.of(name).map(|d| d.name.iter().collect::<Vec<_>>());
    if let Some(rest) = domain.and_then(|domain| below(&labels, &domain)) {
        known(under_domain(rest, zone))
    } else if let Some(rest) = below(&labels, &[b"in-addr", b"arpa"]) {
        known(ipv4(rest).map(Lookup::Reverse))
    } else if let Some(rest) = below(&labels, &[b"ip6", b"arpa"]) {
        known(ipv6(rest).map(Lookup::Reverse))
    } else {
        Lookup::Outside
    }
}

/// The labels before `zone`, if the name ends with it.
fn below<'a, 'b>(labels: &'a [&'b [u8]], zone: &[&[u8]]) -> Option<&'a [&'b [u8]]> {
    let (rest, end) = labels.split_at_checked(labels.len().checked_sub(zone.len())?)?;
    let same = |(a, b): (&&[u8], &&[u8])| a.eq_ignore_ascii_case(b);
    end.iter().zip(zone).all(same).then_some(rest)
}

/// The name with `<dc>.dc`, with `<dc>`, or with neither; another datacenter leaves its label, which
/// is no kind (ruling: M6-Q6).
fn under_domain(labels: &[&[u8]], zone: &Zone) -> Option<Lookup> {
    let dc = zone.datacenter.as_bytes();
    below(labels, &[dc, b"dc"])
        .and_then(|rest| form(rest, true))
        .or_else(|| below(labels, &[dc]).and_then(|rest| form(rest, false)))
        .or_else(|| form(labels, false))
}

/// The forms of dns.md §4 and §10; `dc` if `.dc` stood behind.
fn form(labels: &[&[u8]], dc: bool) -> Option<Lookup> {
    let (kind, before) = labels.split_last()?;
    // dns.md §21: a label with any other byte, or with a dot in it, finds nothing.
    let plain = |l: &&[u8]| l.iter().all(|b| b.is_ascii_graphic() && *b != b'.');
    let before: Vec<&str> = before
        .iter()
        .map(|l| std::str::from_utf8(l).ok().filter(|_| plain(l)))
        .collect::<Option<_>>()?;
    match (kind.to_ascii_lowercase().as_slice(), before.as_slice()) {
        (_, []) => None,
        (b"node", _) => Some(Lookup::Node(before.join("."))),
        (b"service", _) => match rfc2782(&before)? {
            Some((name, tag)) => Some(Lookup::Service { name, tag }),
            None => before.split_last().map(|(name, tag)| Lookup::Service {
                name: (*name).to_owned(),
                tag: (!tag.is_empty()).then(|| tag.join(".")),
            }),
        },
        (b"query", _) if !dc => match rfc2782(&before)? {
            Some((name, None)) if !name.is_empty() => Some(Lookup::Query(name)),
            Some(_) => None,
            None => Some(Lookup::Query(before.join("."))),
        },
        (b"addr", [hex]) => address(hex).map(Lookup::Address),
        (b"virtual", _) => Some(Lookup::Virtual),
        // `connect` and `ingress` find something once unsu has the mesh.
        _ => None,
    }
}

/// `_<name>._tcp`, `_<name>._<tag>`: the name and the tag, if that is not empty (dns.md §4, §21).
/// `Some(None)` for another form, and `None` for one that finds nothing.
#[expect(clippy::option_option)]
fn rfc2782(labels: &[&str]) -> Option<Option<(String, Option<String>)>> {
    let bare: Option<Vec<_>> = labels.iter().map(|l| l.strip_prefix('_')).collect();
    match bare.as_deref() {
        None | Some([_]) => Some(None),
        Some([name, tag]) => {
            let is_any = tag.is_empty() || tag.eq_ignore_ascii_case("tcp");
            let tag = (!is_any).then(|| (*tag).to_owned());
            Some(Some(((*name).to_owned(), tag)))
        }
        Some(_) => None,
    }
}

/// An address in 8 or 32 hex digits (dns.md §4).
fn address(hex: &str) -> Option<IpAddr> {
    // `from_str_radix` takes a sign.
    if !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    match hex.len() {
        8 => Some(Ipv4Addr::from(u32::from_str_radix(hex, 16).ok()?).into()),
        32 => Some(Ipv6Addr::from(u128::from_str_radix(hex, 16).ok()?).into()),
        _ => None,
    }
}

/// Four decimal labels, the last byte first (RFC 1035 §3.5).
fn ipv4(labels: &[&[u8]]) -> Option<IpAddr> {
    let [d, c, b, a] = labels else { return None };
    let dotted = String::from_utf8([*a, *b, *c, *d].join(&b'.')).ok()?;
    Some(IpAddr::V4(dotted.parse().ok()?))
}

/// 32 labels of one hex digit, the last digit first (RFC 3596 §2.5).
fn ipv6(labels: &[&[u8]]) -> Option<IpAddr> {
    let digits: Option<String> = labels
        .iter()
        .rev()
        .map(|l| match l {
            [digit] => Some(char::from(*digit)),
            _ => None,
        })
        .collect();
    address(&digits?).filter(IpAddr::is_ipv6)
}

#[cfg(test)]
mod tests {
    use hickory_proto::op::ResponseCode;
    use proptest::prelude::*;

    use super::*;
    use crate::packet::{Read, read};
    use crate::recording;

    fn zone() -> Zone {
        Zone::new("consul", "", "unsu-ref").unwrap()
    }

    fn look(name: &str) -> Lookup {
        look_in(name, &zone())
    }

    fn look_in(name: &str, zone: &Zone) -> Lookup {
        let labels = name.split('.').filter(|l| !l.is_empty());
        lookup(&Name::from_labels(labels.map(str::as_bytes)).unwrap(), zone)
    }

    fn node(name: &str) -> Lookup {
        Lookup::Node(name.into())
    }
    fn service(name: &str) -> Lookup {
        Lookup::Service {
            name: name.into(),
            tag: None,
        }
    }
    fn tagged(tag: &str, name: &str) -> Lookup {
        Lookup::Service {
            name: name.into(),
            tag: Some(tag.into()),
        }
    }
    fn query(name: &str) -> Lookup {
        Lookup::Query(name.into())
    }

    // req: DNS-001
    #[test]
    fn forms() {
        use Lookup::{Address, Outside, Reverse, Unknown, Virtual};
        let v4 = IpAddr::from([10, 9, 0, 1]);
        let v6: IpAddr = "fd00::5".parse().unwrap();
        let hex_v6 = format!("fd{}5", "0".repeat(29));
        let nibbles = format!("5.{}d.f.ip6.arpa", "0.".repeat(29));
        let table = [
            // dns.md §3, §4
            ("web-1.node.consul", node("web-1")),
            ("web-1.node.unsu-ref.consul", node("web-1")),
            ("WEB-1.NODE.CONSUL", node("WEB-1")),
            ("web-1.node.UNSU-REF.consul", node("web-1")),
            ("web-1.node.otherdc.consul", Unknown),
            ("web.service.consul", service("web")),
            ("dual.service.consul.", service("dual")),
            ("web.service.unsu-ref.consul", service("web")),
            ("dual.service.dc1.consul", Unknown),
            ("primary.web.service.consul", tagged("primary", "web")),
            ("_web._tcp.service.consul", service("web")),
            ("_web._TCP.service.consul", service("web")),
            ("_web._udp.service.consul", tagged("udp", "web")),
            ("_web._primary.service.consul", tagged("primary", "web")),
            ("_web._primary._tcp.service.consul", Unknown),
            ("_web._tcp.service.unsu-ref.consul", service("web")),
            ("web-pq.query.consul", query("web-pq")),
            ("web-pq.query.unsu-ref.consul", query("web-pq")),
            ("web-pq.query.otherdc.consul", Unknown),
            ("_web-pq._tcp.query.consul", query("web-pq")),
            ("svc-.query.consul", query("svc-")),
            ("0a090001.addr.consul", Address(v4)),
            ("0A090001.ADDR.CONSUL", Address(v4)),
            ("0a090001.addr.unsu-ref.consul", Address(v4)),
            (&format!("{hex_v6}.addr.consul"), Address(v6)),
            ("nothex.addr.consul", Unknown),
            ("+a090001.addr.consul", Unknown),
            ("0a09.addr.consul", Unknown),
            ("x.0a090001.addr.consul", Unknown),
            ("web.virtual.consul", Virtual),
            ("web.virtual.unsu-ref.dc.consul", Virtual),
            // Until the mesh is there.
            ("nat.connect.consul", Unknown),
            ("web.ingress.consul", Unknown),
            // §5, §6
            ("consul", Unknown),
            ("unsu-ref.consul", Unknown),
            ("node.consul", Unknown),
            ("service.consul", Unknown),
            ("query.consul", Unknown),
            ("addr.consul", Unknown),
            ("virtual.consul", Unknown),
            ("node.unsu-ref.consul", Unknown),
            ("web.consul", Unknown),
            ("x.unknown.consul", Unknown),
            ("example.com", Outside),
            ("notconsul", Outside),
            ("web.service.notconsul", Outside),
            (".", Outside),
            // §10
            ("1.0.9.10.in-addr.arpa", Reverse(v4)),
            ("1.0.9.10.IN-ADDR.ARPA", Reverse(v4)),
            (&nibbles, Reverse(v6)),
            ("9.10.in-addr.arpa", Unknown),
            ("in-addr.arpa", Unknown),
            ("ip6.arpa", Unknown),
            ("1.0.0.0.9.0.a.0.ip6.arpa", Unknown),
            ("256.0.9.10.in-addr.arpa", Unknown),
            ("x.1.0.9.10.in-addr.arpa", Unknown),
            (&format!("g{}", &nibbles[1..]), Unknown),
            (&format!("55{}", &nibbles[1..]), Unknown),
            ("arpa", Outside),
            ("web-1.node.unsu-ref.dc.consul", node("web-1")),
            ("web.service.unsu-ref.dc.consul", service("web")),
            (
                "primary.web.service.unsu-ref.dc.consul",
                tagged("primary", "web"),
            ),
            ("0a090001.addr.unsu-ref.dc.consul", Address(v4)),
            ("web-pq.query.unsu-ref.dc.consul", Unknown),
            ("web-1.node.otherdc.dc.consul", Unknown),
            ("web-1.node.dc.consul", Unknown),
            ("unsu-ref.dc.consul", Unknown),
            ("web-1.node.unsu-ref.dc", Outside),
            // §21
            ("a.b.node.consul", node("a.b")),
            ("t.u.web.service.consul", tagged("t.u", "web")),
            ("v1.web-pq.query.consul", query("v1.web-pq")),
            ("_web-pq._v1.query.consul", Unknown),
            ("_._tcp.query.consul", Unknown),
            ("_web.service.consul", service("_web")),
            ("a._web.service.consul", tagged("a", "_web")),
            ("_a.web.service.consul", tagged("_a", "web")),
            ("_._tcp.service.consul", service("")),
            ("_web._.service.consul", service("web")),
            ("_web.tcp.service.consul", tagged("_web", "tcp")),
            ("node.node.consul", node("node")),
            ("service.node.unsu-ref.consul", node("service")),
        ];
        for (name, want) in table {
            assert_eq!(look(name), want, "{name}");
        }
    }

    // req: DNS-001
    #[test]
    fn a_label_with_other_bytes_finds_nothing() {
        // dns.md §21
        for label in ["\u{ff}", "a b", "a.b", "a\0", "a\x7f"] {
            for kind in ["node", "service", "query", "addr", "virtual"] {
                let labels = [label.as_bytes(), kind.as_bytes(), b"consul"];
                let name = Name::from_labels(labels).unwrap();
                let got = lookup(&name, &zone());
                assert_eq!(got, Lookup::Unknown, "{label:?} {kind}");
            }
        }
    }

    // req: DNS-001
    #[test]
    fn another_domain_and_datacenter() {
        // The names of a datacenter called `node` are read as unsu writes them.
        let zone = Zone::new("Example.org", "", "node").unwrap();
        for (name, want) in [
            ("web-1.node.example.ORG", node("web-1")),
            ("web-1.node.node.example.org", node("web-1")),
            ("web.service.node.dc.example.org", service("web")),
            ("web-1.node.consul", Lookup::Outside),
            ("org", Lookup::Outside),
            ("example.org", Lookup::Unknown),
        ] {
            assert_eq!(look_in(name, &zone), want, "{name}");
        }
    }

    // req: DNS-001, DNS-002
    #[test]
    fn the_recordings_agree() {
        let lines = recording::load("queries");
        assert_eq!(lines.len(), 180);
        for r in lines {
            let Read::Asked(asked) = read(&r.request, false) else {
                panic!("{}", r.query);
            };
            let got = lookup(&asked.query.name, &zone());
            let code = r.response.metadata.response_code;
            assert_eq!(
                got == Lookup::Outside,
                code == ResponseCode::Refused,
                "{}",
                r.query
            );
            // SOA and NS are answered for names that are not there (dns.md §5); `connect` waits
            // for the mesh.
            let mut query = r.query.split(' ');
            let (name, kind) = (query.next().unwrap(), query.next().unwrap());
            if got == Lookup::Unknown
                && !["SOA", "NS"].contains(&kind)
                && !name.contains("nat.connect")
            {
                assert_eq!(code, ResponseCode::NXDomain, "{}", r.query);
            }
        }
    }

    // req: DNS-001
    #[test]
    fn domains() {
        // ruling: M6-Q26
        for (domain, name) in [
            ("consul", "consul."),
            // dns.md §18
            ("Consul.", "consul."),
            ("a-b.c_d.example", "a-b.c_d.example."),
        ] {
            let zone = Zone::new(domain, domain, "dc1").unwrap();
            for domain in [&zone.domain, zone.alt.as_ref().unwrap()] {
                assert_eq!(domain.name.to_ascii(), name);
                assert_eq!(domain.mname.to_ascii(), format!("ns.{name}"));
                assert_eq!(domain.rname.to_ascii(), format!("hostmaster.{name}"));
            }
        }
        let long = "a".repeat(64);
        // As a name it fits, but not its SOA.
        let names = vec!["a".repeat(61); 4].join(".");
        for bad in [
            "", ".", "..", "a..b", ".a", "a b", "a\\.b", "*.a", "é", &long, &names,
        ] {
            let got = Zone::new(bad, "", "dc1").map(|_| ());
            assert_eq!(got, Err(BadDomain("domain")), "{bad}");
            let got = Zone::new("consul", bad, "dc1").map(|_| ());
            // An empty one is none.
            let want = if bad.is_empty() {
                Ok(())
            } else {
                Err(BadDomain("alt_domain"))
            };
            assert_eq!(got, want, "{bad}");
        }
        assert_eq!(
            BadDomain("domain").to_string(),
            "domain must be a DNS name other than the root"
        );
    }

    // req: DNS-001
    #[test]
    fn a_domain_below_the_other() {
        for (domain, alt) in [("consul", "x.consul"), ("x.consul", "consul")] {
            let zone = Zone::new(domain, alt, "dc1").unwrap();
            for name in ["web-1.node.consul", "web-1.node.x.consul"] {
                assert_eq!(look_in(name, &zone), node("web-1"), "{domain} {name}");
            }
        }
    }

    proptest! {
        // req: DNS-001, SEC-007, ARC-6
        #[test]
        fn any_name_in_any_case(
            random in prop::collection::vec(prop::collection::vec(any::<u8>(), 1..20), 0..4),
            known in prop::collection::vec(
                prop::sample::select(vec![
                    "node", "service", "query", "addr", "virtual", "unsu-ref", "dc", "_web", "_tcp",
                    "0a090001", "10", "in-addr", "arpa",
                ]),
                0..6,
            ),
            domain: bool,
            upper: u64,
        ) {
            let known = known.iter().map(|l| l.as_bytes().to_vec());
            let mut labels: Vec<_> = random.into_iter().chain(known).collect();
            if domain {
                labels.push(b"consul".to_vec());
            }
            let as_sent = lookup(&Name::from_labels(labels.clone()).unwrap(), &zone());
            for (i, b) in labels.iter_mut().flatten().enumerate() {
                if upper >> (i % 64) & 1 == 1 {
                    b.make_ascii_uppercase();
                }
            }
            let mixed = lookup(&Name::from_labels(labels).unwrap(), &zone());
            let fold = |l: &Lookup| format!("{l:?}").to_ascii_lowercase();
            prop_assert_eq!(fold(&as_sent), fold(&mixed));
        }
    }
}
