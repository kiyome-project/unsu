//! A minimal memberlist/Serf member: joins via TCP push/pull, answers pings,
//! serves push/pull, and refutes suspicion of itself. It does not probe
//! others (enough to prove interoperability, not a failure detector).

use std::collections::BTreeMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UdpSocket};

use crate::msgpack::{Error, Value};
use crate::wire::{self, *};

/// memberlist node states.
pub const STATE_ALIVE: u64 = 0;

#[derive(Clone)]
pub struct Config {
    pub name: String,
    pub bind: SocketAddr,
    /// The address peers reach us at (defaults to `bind`).
    pub advertise: Option<SocketAddr>,
    pub keys: Vec<Vec<u8>>,
    /// Speak Serf on top: tags in meta and Serf push/pull user state.
    pub serf_tags: Option<BTreeMap<String, String>>,
}

#[derive(Debug, Clone)]
pub struct Member {
    pub name: String,
    pub addr: Vec<u8>,
    pub port: u16,
    pub meta: Vec<u8>,
    pub incarnation: u32,
    pub state: u64,
    pub vsn: Vec<u8>,
}

pub struct Node {
    cfg: Config,
    udp: UdpSocket,
    members: Mutex<BTreeMap<String, Member>>,
}

pub fn log(event: &str, detail: impl std::fmt::Display) {
    println!(
        "{{\"event\":\"{event}\",\"detail\":{:?}}}",
        detail.to_string()
    );
}

impl Node {
    pub async fn start(cfg: Config) -> std::io::Result<Arc<Node>> {
        let udp = UdpSocket::bind(cfg.bind).await?;
        let tcp = TcpListener::bind(cfg.bind).await?;
        let node = Arc::new(Node {
            cfg,
            udp,
            members: Mutex::new(BTreeMap::new()),
        });
        let me = node.self_member(1);
        node.members.lock().unwrap().insert(me.name.clone(), me);

        let n = Arc::clone(&node);
        tokio::spawn(async move { n.packet_loop().await });
        let n = Arc::clone(&node);
        tokio::spawn(async move {
            while let Ok((conn, from)) = tcp.accept().await {
                let n = Arc::clone(&n);
                tokio::spawn(async move {
                    if let Err(e) = n.handle_stream(conn).await {
                        log("stream-error", format!("{from}: {e}"));
                    }
                });
            }
        });
        Ok(node)
    }

    fn key(&self) -> Option<&[u8]> {
        self.cfg.keys.first().map(Vec::as_slice)
    }

    fn self_member(&self, incarnation: u32) -> Member {
        let advertise = self.cfg.advertise.unwrap_or(self.cfg.bind);
        let addr = match advertise.ip() {
            IpAddr::V4(ip) => ip.octets().to_vec(),
            IpAddr::V6(ip) => ip.octets().to_vec(),
        };
        let (meta, vsn) = match &self.cfg.serf_tags {
            Some(tags) => {
                let mut meta = vec![0xff];
                Value::Map(
                    tags.iter()
                        .map(|(k, v)| (Value::str(k), Value::str(v)))
                        .collect(),
                )
                .encode(&mut meta);
                // protocol min/max/cur, Serf delegate min/max/cur
                (meta, vec![1, 5, 2, 2, 5, 4])
            }
            None => (Vec::new(), vec![1, 5, 2, 0, 0, 0]),
        };
        Member {
            name: self.cfg.name.clone(),
            addr,
            port: advertise.port(),
            meta,
            incarnation,
            state: STATE_ALIVE,
            vsn,
        }
    }

    pub fn members(&self) -> Vec<String> {
        self.members
            .lock()
            .unwrap()
            .values()
            .map(|m| format!("{}:{}", m.name, m.state))
            .collect()
    }

    /// Joins via a TCP push/pull with `join = true`.
    pub async fn join(&self, peer: SocketAddr) -> Result<usize, Box<dyn std::error::Error>> {
        let mut conn =
            tokio::time::timeout(Duration::from_secs(5), TcpStream::connect(peer)).await??;
        conn.write_all(&seal_stream(&self.local_state(true), self.key())?)
            .await?;
        let (kind, body) = read_stream(&mut conn, &self.cfg.keys).await?;
        if kind == ERR {
            return Err(Box::new(Error(format!(
                "remote error: {:?}",
                Value::decode(&body)?.0
            ))));
        }
        if kind != PUSH_PULL {
            return Err(Box::new(Error(format!(
                "expected push/pull, got type {kind}"
            ))));
        }
        let (_, nodes, user) =
            parse_push_pull(&body)?.ok_or_else(|| Error("truncated push/pull".into()))?;
        let n = nodes.len();
        self.merge(nodes, &user);
        Ok(n)
    }

    /// `[PUSH_PULL] header nodes… userstate`
    fn local_state(&self, join: bool) -> Vec<u8> {
        let nodes: Vec<Member> = self.members.lock().unwrap().values().cloned().collect();
        let user = self.serf_state();
        let mut out = vec![PUSH_PULL];
        Value::record(vec![
            ("Nodes", Value::Uint(nodes.len() as u64)),
            ("UserStateLen", Value::Uint(user.len() as u64)),
            ("Join", Value::Bool(join)),
        ])
        .encode(&mut out);
        for m in &nodes {
            Value::record(vec![
                ("Name", Value::str(&m.name)),
                ("Addr", Value::Raw(m.addr.clone())),
                ("Port", Value::Uint(u64::from(m.port))),
                ("Meta", Value::Raw(m.meta.clone())),
                ("Incarnation", Value::Uint(u64::from(m.incarnation))),
                ("State", Value::Uint(m.state)),
                ("Vsn", Value::Raw(m.vsn.clone())),
            ])
            .encode(&mut out);
        }
        out.extend_from_slice(&user);
        out
    }

    /// Serf's push/pull user state: `[2] messagePushPull`.
    fn serf_state(&self) -> Vec<u8> {
        if self.cfg.serf_tags.is_none() {
            return Vec::new();
        }
        let names: Vec<String> = self.members.lock().unwrap().keys().cloned().collect();
        let mut out = vec![2];
        Value::record(vec![
            ("LTime", Value::Uint(1)),
            (
                "StatusLTimes",
                Value::Map(
                    names
                        .iter()
                        .map(|n| (Value::str(n), Value::Uint(1)))
                        .collect(),
                ),
            ),
            ("LeftMembers", Value::Array(Vec::new())),
            ("EventLTime", Value::Uint(1)),
            ("Events", Value::Nil),
            ("QueryLTime", Value::Uint(1)),
        ])
        .encode(&mut out);
        out
    }

    fn merge(&self, nodes: Vec<Member>, user: &[u8]) {
        if !user.is_empty() {
            match Value::decode(&user[1..]) {
                Ok((v, _)) if user[0] == 2 => log("serf-state", format!("{v:?}")),
                other => log("serf-state-error", format!("type {} {other:?}", user[0])),
            }
        }
        let mut members = self.members.lock().unwrap();
        for m in nodes {
            if m.name == self.cfg.name {
                continue;
            }
            log(
                "member",
                format!(
                    "{} state={} vsn={:?} meta={}",
                    m.name,
                    m.state,
                    m.vsn,
                    describe_meta(&m.meta)
                ),
            );
            members.insert(m.name.clone(), m);
        }
    }

    async fn handle_stream(&self, mut conn: TcpStream) -> Result<(), Box<dyn std::error::Error>> {
        let (kind, body) = read_stream(&mut conn, &self.cfg.keys).await?;
        match kind {
            PUSH_PULL => {
                let (join, nodes, user) =
                    parse_push_pull(&body)?.ok_or_else(|| Error("truncated push/pull".into()))?;
                log("push-pull-in", format!("join={join} nodes={}", nodes.len()));
                conn.write_all(&seal_stream(&self.local_state(false), self.key())?)
                    .await?;
                self.merge(nodes, &user);
            }
            PING => {
                let (ping, _) = Value::decode(&body)?;
                let ack = message(
                    ACK_RESP,
                    &Value::record(vec![
                        (
                            "SeqNo",
                            ping.get("SeqNo").cloned().unwrap_or(Value::Uint(0)),
                        ),
                        ("Payload", Value::Nil),
                    ]),
                );
                conn.write_all(&seal_stream(&ack, self.key())?).await?;
            }
            other => log("stream-ignored", format!("type {other}")),
        }
        Ok(())
    }

    async fn packet_loop(self: Arc<Self>) {
        let mut buf = vec![0u8; 65536];
        loop {
            let Ok((n, from)) = self.udp.recv_from(&mut buf).await else {
                continue;
            };
            match open_packet(&buf[..n], &self.cfg.keys) {
                Ok(msg) => {
                    if let Err(e) = self.handle_packet(&msg, from, 0).await {
                        log("packet-error", format!("{from}: {e}"));
                    }
                }
                Err(e) => log("packet-error", format!("{from}: {e}")),
            }
        }
    }

    async fn handle_packet(&self, msg: &[u8], from: SocketAddr, depth: u8) -> Result<(), Error> {
        let (&kind, body) = msg
            .split_first()
            .ok_or_else(|| Error("empty packet".into()))?;
        match kind {
            COMPOUND if depth < 4 => {
                for part in split_compound(body)? {
                    Box::pin(self.handle_packet(part, from, depth + 1)).await?;
                }
            }
            COMPRESS if depth < 4 => {
                let plain = decompress(&Value::decode(body)?.0)?;
                log(
                    "packet-lzw",
                    format!("{} -> {} bytes", body.len(), plain.len()),
                );
                Box::pin(self.handle_packet(&plain, from, depth + 1)).await?;
            }
            PING => {
                let (ping, _) = Value::decode(body)?;
                if ping
                    .get("Node")
                    .and_then(Value::as_str)
                    .is_some_and(|n| !n.is_empty() && n != self.cfg.name)
                {
                    return Ok(());
                }
                let to = reply_addr(&ping).unwrap_or(from);
                let ack = message(
                    ACK_RESP,
                    &Value::record(vec![
                        (
                            "SeqNo",
                            ping.get("SeqNo").cloned().unwrap_or(Value::Uint(0)),
                        ),
                        ("Payload", Value::Nil),
                    ]),
                );
                self.send(&ack, to).await?;
                log("ping-ack", to);
            }
            SUSPECT | DEAD => {
                let (v, _) = Value::decode(body)?;
                if v.get("Node").and_then(Value::as_str) == Some(self.cfg.name.as_str()) {
                    let inc = v.get("Incarnation").and_then(Value::as_u64).unwrap_or(0) as u32 + 1;
                    log("refute", format!("type {kind} incarnation {inc}"));
                    self.refute(inc).await?;
                }
            }
            ALIVE => {
                let (v, _) = Value::decode(body)?;
                log(
                    "alive",
                    v.get("Node").and_then(Value::as_str).unwrap_or("?"),
                );
            }
            INDIRECT_PING | ACK_RESP | NACK_RESP | USER => {}
            other => log("packet-ignored", format!("type {other}")),
        }
        Ok(())
    }

    async fn refute(&self, incarnation: u32) -> Result<(), Error> {
        let me = self.self_member(incarnation);
        self.members
            .lock()
            .unwrap()
            .insert(me.name.clone(), me.clone());
        let alive = message(
            ALIVE,
            &Value::record(vec![
                ("Incarnation", Value::Uint(u64::from(incarnation))),
                ("Node", Value::str(&me.name)),
                ("Addr", Value::Raw(me.addr)),
                ("Port", Value::Uint(u64::from(me.port))),
                ("Meta", Value::Raw(me.meta)),
                ("Vsn", Value::Raw(me.vsn)),
            ]),
        );
        let peers: Vec<SocketAddr> = self
            .members
            .lock()
            .unwrap()
            .values()
            .filter(|m| m.name != self.cfg.name)
            .filter_map(member_addr)
            .collect();
        for peer in peers {
            self.send(&alive, peer).await?;
        }
        Ok(())
    }

    async fn send(&self, msg: &[u8], to: SocketAddr) -> Result<(), Error> {
        let packet = seal_packet(msg, self.key())?;
        self.udp
            .send_to(&packet, to)
            .await
            .map_err(|e| Error(e.to_string()))?;
        Ok(())
    }
}

fn member_addr(m: &Member) -> Option<SocketAddr> {
    ip_from(&m.addr).map(|ip| SocketAddr::new(ip, m.port))
}

fn ip_from(b: &[u8]) -> Option<IpAddr> {
    match b.len() {
        4 => Some(IpAddr::from(<[u8; 4]>::try_from(b).ok()?)),
        16 => {
            let v6 = std::net::Ipv6Addr::from(<[u8; 16]>::try_from(b).ok()?);
            Some(v6.to_ipv4_mapped().map_or(IpAddr::V6(v6), IpAddr::V4))
        }
        _ => None,
    }
}

fn reply_addr(ping: &Value) -> Option<SocketAddr> {
    let ip = ip_from(ping.get("SourceAddr")?.as_bytes()?)?;
    let port = u16::try_from(ping.get("SourcePort")?.as_u64()?).ok()?;
    (port > 0).then_some(SocketAddr::new(ip, port))
}

fn describe_meta(meta: &[u8]) -> String {
    match meta.split_first() {
        Some((0xff, rest)) => Value::decode(rest).map_or_else(
            |e| e.to_string(),
            |(v, _)| {
                let Value::Map(entries) = v else {
                    return "?".into();
                };
                entries
                    .iter()
                    .map(|(k, v)| {
                        format!(
                            "{}={}",
                            k.as_str().unwrap_or("?"),
                            v.as_str().unwrap_or("?")
                        )
                    })
                    .collect::<Vec<_>>()
                    .join(",")
            },
        ),
        _ => String::from_utf8_lossy(meta).into_owned(),
    }
}

/// Parses `header nodes… userstate`; `Ok(None)` if more bytes are needed.
/// A decoded push/pull: join flag, node states, delegate user state.
pub type PushPull = (bool, Vec<Member>, Vec<u8>);

pub fn parse_push_pull(buf: &[u8]) -> Result<Option<PushPull>, Error> {
    let Some((header, mut pos)) = need_more(Value::decode(buf))? else {
        return Ok(None);
    };
    let count = header.get("Nodes").and_then(Value::as_u64).unwrap_or(0);
    let user_len = header
        .get("UserStateLen")
        .and_then(Value::as_u64)
        .unwrap_or(0) as usize;
    if count > 1 << 20 || user_len > 20 << 20 {
        return Err(Error("push/pull exceeds limits".into()));
    }
    let mut nodes = Vec::new();
    for _ in 0..count {
        let Some((n, used)) = need_more(Value::decode(&buf[pos..]))? else {
            return Ok(None);
        };
        pos += used;
        let str_field = |f: &str| {
            n.get(f)
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string()
        };
        let bytes_field = |f: &str| {
            n.get(f)
                .and_then(Value::as_bytes)
                .unwrap_or_default()
                .to_vec()
        };
        let num = |f: &str| n.get(f).and_then(Value::as_u64).unwrap_or(0);
        nodes.push(Member {
            name: str_field("Name"),
            addr: bytes_field("Addr"),
            port: num("Port") as u16,
            meta: bytes_field("Meta"),
            incarnation: num("Incarnation") as u32,
            state: num("State"),
            vsn: bytes_field("Vsn"),
        });
    }
    let Some(user) = buf.get(pos..pos + user_len) else {
        return Ok(None);
    };
    let join = matches!(header.get("Join"), Some(Value::Bool(true)));
    Ok(Some((join, nodes, user.to_vec())))
}

fn need_more<T>(r: Result<T, Error>) -> Result<Option<T>, Error> {
    match r {
        Ok(v) => Ok(Some(v)),
        Err(e) if e.0.starts_with("truncated") => Ok(None),
        Err(e) => Err(e),
    }
}

/// Reads one stream message: decrypts, decompresses, and for plaintext keeps
/// reading until the message parses. Returns the type and the body.
pub async fn read_stream(
    conn: &mut TcpStream,
    keys: &[Vec<u8>],
) -> Result<(u8, Vec<u8>), Box<dyn std::error::Error>> {
    let mut first = [0u8; 1];
    tokio::time::timeout(Duration::from_secs(10), conn.read_exact(&mut first)).await??;
    if first[0] == ENCRYPT {
        let mut len = [0u8; 4];
        conn.read_exact(&mut len).await?;
        let n = u32::from_be_bytes(len) as usize;
        if n > 20 << 20 {
            return Err(Box::new(Error("encrypted stream too large".into())));
        }
        let mut sealed = vec![0u8; n];
        conn.read_exact(&mut sealed).await?;
        let aad = [&[ENCRYPT][..], &len[..]].concat();
        let plain = wire::decrypt(keys, &sealed, &aad)?;
        return Ok(unwrap_compressed(plain)?);
    }
    if !keys.is_empty() {
        return Err(Box::new(Error(
            "encryption is configured but the stream is plaintext".into(),
        )));
    }
    let mut buf = Vec::new();
    let mut chunk = vec![0u8; 65536];
    loop {
        let complete = match first[0] {
            COMPRESS => need_more(Value::decode(&buf))?.is_some(),
            PUSH_PULL => parse_push_pull(&buf)?.is_some(),
            _ => need_more(Value::decode(&buf))?.is_some(),
        };
        if complete {
            let mut msg = vec![first[0]];
            msg.extend_from_slice(&buf);
            return Ok(unwrap_compressed(msg)?);
        }
        let n = tokio::time::timeout(Duration::from_secs(10), conn.read(&mut chunk)).await??;
        if n == 0 {
            return Err(Box::new(Error("stream closed mid-message".into())));
        }
        buf.extend_from_slice(&chunk[..n]);
    }
}

fn unwrap_compressed(msg: Vec<u8>) -> Result<(u8, Vec<u8>), Error> {
    let (&kind, body) = msg
        .split_first()
        .ok_or_else(|| Error("empty stream message".into()))?;
    if kind == COMPRESS {
        let plain = decompress(&Value::decode(body)?.0)?;
        log(
            "stream-lzw",
            format!("{} -> {} bytes", body.len(), plain.len()),
        );
        let (&inner, rest) = plain
            .split_first()
            .ok_or_else(|| Error("empty decompressed message".into()))?;
        return Ok((inner, rest.to_vec()));
    }
    Ok((kind, body.to_vec()))
}
