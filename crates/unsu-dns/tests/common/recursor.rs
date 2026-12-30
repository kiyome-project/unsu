//! A resolver on loopback, as `resolver()` in `fixtures/dns/m6/probe.py`: what it does stands in the
//! first label of the name asked. One with a `1` in front makes recursor 1 do it, and the others
//! answer as to `ok`. It asks nobody.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use hickory_proto::op::{Message, ResponseCode};
use hickory_proto::rr::rdata::{A, AAAA, CNAME, SOA};
use hickory_proto::rr::{Name, RData, Record, RecordType};
use nix::sys::resource::{Resource, getrlimit, setrlimit};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::task::JoinSet;

/// A query that came.
#[derive(Debug, Clone)]
pub struct Got {
    /// Name, type and the rest, as the recursor read them.
    pub query: Message,
    pub from: SocketAddr,
    pub tcp: bool,
}

impl Got {
    /// The name, as it was written.
    pub fn name(&self) -> String {
        self.query.queries[0].name.to_string()
    }
}

/// It runs until it is dropped.
pub struct Recursor {
    /// The same port for UDP and TCP.
    pub addr: SocketAddr,
    got: Arc<Mutex<Vec<Got>>>,
    _tasks: JoinSet<()>,
}

impl Recursor {
    /// Its answers have `me` in them.
    pub async fn start(me: u8) -> Self {
        let (udp, tcp) = both("127.0.0.1").await;
        Self::on(me, udp, Some(tcp))
    }

    /// The same, but it refuses connections.
    pub async fn without_tcp(me: u8) -> Self {
        Self::on(me, UdpSocket::bind("127.0.0.1:0").await.unwrap(), None)
    }

    fn on(me: u8, udp: UdpSocket, tcp: Option<TcpListener>) -> Self {
        let addr = udp.local_addr().unwrap();
        let got = Arc::<Mutex<Vec<Got>>>::default();
        let mut tasks = JoinSet::new();
        let keep = Arc::clone(&got);
        tasks.spawn(async move {
            let mut packet = [0; 4096];
            loop {
                let (len, from) = udp.recv_from(&mut packet).await.unwrap();
                if let Some(reply) = answer(me, &packet[..len], from, false, &keep) {
                    udp.send_to(&reply, from).await.unwrap();
                }
            }
        });
        let keep = Arc::clone(&got);
        tasks.spawn(async move {
            let mut open = JoinSet::new();
            while let Some(tcp) = &tcp {
                let (io, from) = tcp.accept().await.unwrap();
                open.spawn(connection(me, io, from, Arc::clone(&keep)));
            }
        });
        Self {
            addr,
            got,
            _tasks: tasks,
        }
    }

    /// What came until now.
    pub fn got(&self) -> Vec<Got> {
        self.got.lock().unwrap().clone()
    }
}

/// Sockets on one port of `ip`.
pub async fn both(ip: &str) -> (UdpSocket, TcpListener) {
    for _ in 0..20 {
        let udp = UdpSocket::bind((ip, 0)).await.unwrap();
        if let Ok(tcp) = TcpListener::bind(udp.local_addr().unwrap()).await {
            return (udp, tcp);
        }
    }
    panic!("no port is free for UDP and TCP");
}

async fn connection(me: u8, mut io: TcpStream, from: SocketAddr, got: Arc<Mutex<Vec<Got>>>) {
    while let Ok(len) = io.read_u16().await {
        let mut packet = vec![0; len.into()];
        io.read_exact(&mut packet).await.unwrap();
        if let Some(reply) = answer(me, &packet, from, true, &got) {
            let len = u16::try_from(reply.len()).unwrap();
            let framed = [&len.to_be_bytes(), &reply[..]].concat();
            io.write_all(&framed).await.unwrap();
        }
    }
}

fn answer(
    me: u8,
    packet: &[u8],
    from: SocketAddr,
    tcp: bool,
    got: &Mutex<Vec<Got>>,
) -> Option<Vec<u8>> {
    let query = Message::from_vec(packet).unwrap();
    let asked = query.queries[0].clone();
    let (id, rd) = (query.metadata.id, query.metadata.recursion_desired);
    got.lock().unwrap().push(Got { query, from, tcp });
    let label = String::from_utf8(asked.name.iter().next()?.to_ascii_lowercase()).unwrap();
    let does = match label.strip_prefix('1') {
        Some(does) if me == 1 => does,
        Some(_) => "ok",
        None => &label,
    };
    let code = match does {
        "slow" => return None,
        "nx" => ResponseCode::NXDomain,
        "servfail" => ResponseCode::ServFail,
        "refused" => ResponseCode::Refused,
        "notimp" => ResponseCode::NotImp,
        "formerr" => ResponseCode::FormErr,
        _ => ResponseCode::NoError,
    };
    let mut m = Message::response(id, hickory_proto::op::OpCode::Query);
    m.metadata.recursion_desired = rd;
    m.metadata.recursion_available = does != "raoff";
    m.metadata.authoritative = does == "aa";
    m.metadata.truncation = does == "tc" && !tcp;
    m.metadata.response_code = code;
    let name = |s: &str| Name::from_ascii(s).unwrap();
    let a = |n: Name| Record::from_rdata(n, 77, RData::A(A::new(10, 60, 0, me)));
    let cname =
        |to: &str| Record::from_rdata(asked.name.clone(), 88, RData::CNAME(CNAME(name(to))));
    if matches!(does, "nx" | "empty") {
        let soa = SOA::new(name("ns.test."), name("root.test."), 1, 2, 3, 4, 5);
        m.authorities
            .push(Record::from_rdata(name("test."), 66, RData::SOA(soa)));
    } else if code == ResponseCode::NoError && !m.metadata.truncation {
        m.answers = match (does, asked.query_type) {
            ("alias", _) => vec![cname("ok.alias.test."), a(name("ok.alias.test."))],
            ("half", _) => vec![cname("ok.half.test.")],
            ("back", _) => vec![cname("web-1.node.consul.")],
            // Not in `probe.py`. 512 bytes hold the first only with names that are pointers.
            ("some", _) => vec![a(asked.name.clone()); 20],
            // 512 bytes hold the first, but not beside another record, and not
            // the second.
            ("full", _) => vec![a(asked.name.clone()); 28],
            ("long", _) => vec![a(asked.name.clone()); 40],
            (_, RecordType::A | RecordType::ANY) => vec![a(asked.name.clone())],
            (_, RecordType::AAAA) => {
                let ip = AAAA::new(0xfd00, 0, 0, 0, 0, 0, 0, me.into());
                vec![Record::from_rdata(asked.name.clone(), 77, RData::AAAA(ip))]
            }
            _ => vec![],
        };
    }
    m.queries.push(asked);
    Some(m.to_vec().unwrap())
}

/// The most files that may be open from now on. The places for those who wait are a thirty-second.
pub fn open_files(n: u64) {
    let (_, hard) = getrlimit(Resource::RLIMIT_NOFILE).unwrap();
    setrlimit(Resource::RLIMIT_NOFILE, n.min(hard), hard).unwrap();
}

/// `recursors` with these, and `more` in `dns_config`.
pub fn recursors(of: &[SocketAddr], more: &str) -> String {
    let list: Vec<String> = of.iter().map(|a| format!("\"{a}\"")).collect();
    format!(
        "recursors = [{}]\ndns_config {{ {more} }}\n",
        list.join(", ")
    )
}

/// The shortest wait for a recursor that a busy machine does not take for a silent one.
pub const SHORT: Duration = Duration::from_millis(500);
