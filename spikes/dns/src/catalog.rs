//! The fixed catalog snapshot that `fixtures/dns/setup.sh` registered (plus the two compose
//! nodes the recordings also saw: `client-1` and the three servers).
use std::net::{Ipv4Addr, Ipv6Addr};

#[derive(Clone, PartialEq, Debug)]
pub enum Addr {
    V4(Ipv4Addr),
    V6(Ipv6Addr),
    Host(String),
}
impl Addr {
    fn parse(s: &str) -> Self {
        if let Ok(v) = s.parse() {
            Addr::V4(v)
        } else if let Ok(v) = s.parse() {
            Addr::V6(v)
        } else {
            Addr::Host(s.into())
        }
    }
}

pub struct Node {
    pub name: String,
    pub addr: Addr,
    pub meta: Vec<(String, String)>,
}
pub struct Svc {
    pub name: String,
    pub node: String,
    pub tags: Vec<String>,
    pub port: u16,
    pub addr: Option<Addr>,
    pub native: bool,
}
pub struct Catalog {
    pub nodes: Vec<Node>,
    pub svcs: Vec<Svc>,
}
impl Catalog {
    pub fn node(&self, n: &str) -> Option<&Node> {
        self.nodes.iter().find(|x| x.name == n)
    }

    /// Mirrors `setup.sh`; `client_ip` is the compose address of `client-1` (read from the recordings).
    pub fn recorded(client_ip: Ipv4Addr) -> Self {
        let mut c = Catalog {
            nodes: vec![],
            svcs: vec![],
        };
        let mut node = |n: &str, a: &str, meta: &[(&str, &str)]| {
            let meta = meta
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect();
            c.nodes.push(Node {
                name: n.into(),
                addr: Addr::parse(a),
                meta,
            });
        };
        node("web-1", "10.9.0.1", &[("rack", "r1"), ("zone", "a")]);
        node("web-2", "10.9.0.2", &[]);
        node("web-3", "10.9.0.3", &[]);
        node("v6-1", "fd00::5", &[]);
        node("cname-1", "backend.example.com", &[]);
        node("dual-1", "10.9.0.9", &[]);
        node("nat-1", "10.9.0.7", &[]);
        for i in 1..=20 {
            node(&format!("big-{i}"), &format!("10.9.2.{i}"), &[]);
        }
        node(
            "client-1",
            &client_ip.to_string(),
            &[("consul-network-segment", ""), ("consul-version", "2.1.1")],
        );
        let mut svc =
            |n: &str, node: &str, tags: &[&str], port: u16, addr: Option<&str>, native| {
                c.svcs.push(Svc {
                    name: n.into(),
                    node: node.into(),
                    tags: tags.iter().map(|t| t.to_string()).collect(),
                    port,
                    addr: addr.map(Addr::parse),
                    native,
                });
            };
        svc("web", "web-1", &["primary", "v1"], 8080, None, false);
        svc("web", "web-2", &["secondary", "v1"], 8081, None, false);
        svc(
            "web",
            "web-3",
            &["secondary", "v2"],
            8082,
            Some("10.9.1.3"),
            false,
        );
        svc("v6svc", "v6-1", &["t"], 9000, None, false);
        svc("cn", "cname-1", &[], 7000, None, false);
        // tagged addresses: A answers the lan address, which equals the node address
        svc("dual", "dual-1", &[], 7100, None, false);
        svc("nat", "nat-1", &[], 7200, None, true);
        for i in 1..=20u16 {
            svc("big", &format!("big-{i}"), &[], 6000 + i, None, false);
        }
        c
    }
}
